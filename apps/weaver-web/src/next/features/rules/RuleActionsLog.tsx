// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { Cell, GridHeader, GridRow } from "@/next/components/rows";
import { formatDate } from "@/next/data/format";
import { testIds } from "@/next/testids";
import type { ScriptJob } from "./builder-model";
import { ListPlaceholder, MoreButton } from "./list-parts";
import { scriptJobName } from "./rule-labels";
import {
  actionValueLabel,
  type ActionResult,
  type ActionValueLabel,
  type RuleAction,
} from "./rules-model";

export type RuleActionsLogProps = {
  actions: readonly RuleAction[];
  /** Names the script jobs the actions ran. */
  scriptJobs: readonly ScriptJob[];
  showRule: boolean;
  hasMore: boolean;
  onMore: () => void;
  onOpenJob: (jobId: string) => void;
  onOpenRule: (ruleId: number) => void;
  loading?: boolean;
};

const ID = "rule-actions";
/** A phone leads with the download and its result; the rest goes under them. */
const COLUMNS = {
  base: "minmax(0, 1fr) auto",
  sm: "140px minmax(0, 1fr) minmax(0, 1fr) 130px",
};
const COLUMNS_WITH_RULE = {
  base: "minmax(0, 1fr) auto",
  sm: "140px minmax(0, 0.8fr) minmax(0, 1fr) minmax(0, 1fr) 130px",
};

function resultTone(result: ActionResult): string {
  switch (result) {
    case "APPLIED":
      return "text-wv-secondary";
    case "FAILED":
      return "text-wv-error-text";
    case "NO_MATCH_AT_EXECUTION":
    case "UNKNOWN_AT_EXECUTION":
    case "NOT_APPLICABLE":
    case "JOB_GONE":
      return "text-wv-muted";
    default: {
      const unhandled: never = result;
      return unhandled;
    }
  }
}

/** A name in a cell that opens what it names. */
function NameButton({
  name,
  onClick,
  testId,
  className,
}: {
  name: string;
  onClick: () => void;
  testId: string;
  className: string;
}) {
  return (
    <button
      type="button"
      title={name}
      onClick={onClick}
      data-testid={testId}
      className={cn(
        "wv-tap max-w-full min-w-0 cursor-pointer justify-self-start text-left text-[13px] text-wv-accent hover:underline",
        className,
      )}
    >
      <span className="block truncate">{name}</span>
    </button>
  );
}

/** What the rules did, newest first as the server gives it. */
export function RuleActionsLog({
  actions,
  scriptJobs,
  showRule,
  hasMore,
  onMore,
  onOpenJob,
  onOpenRule,
  loading = false,
}: RuleActionsLogProps) {
  const t = useTranslate();
  if (actions.length === 0) {
    return (
      <ListPlaceholder
        id={ID}
        empty={t("next.rules.actions.none")}
        loading={loading}
      />
    );
  }
  const valueText = (value: ActionValueLabel): string => {
    if ("key" in value) {
      return t(value.key);
    }
    return "text" in value
      ? value.text
      : scriptJobName(scriptJobs, value.scriptJob);
  };
  const columns = showRule ? COLUMNS_WITH_RULE : COLUMNS;
  return (
    <div className="flex min-w-0 flex-col" aria-busy={loading}>
      <GridHeader
        columns={columns}
        className="max-sm:hidden"
        cells={[
          t("next.rules.column.time"),
          ...(showRule ? [t("next.rules.column.rule")] : []),
          t("next.rules.column.download"),
          t("next.rules.column.action"),
          t("next.rules.column.result"),
        ]}
      />
      {actions.map((action) => {
        const value = actionValueLabel(action);
        const kind = t(`next.rules.action.${action.kind}`);
        const shown = value === null ? null : valueText(value);
        return (
          <GridRow
            key={action.id}
            columns={columns}
            testId={testIds.row(ID, action.id)}
            className="min-h-10 border-b border-wv-hairline px-4 py-[10px] max-sm:!gap-y-1 sm:px-[22px]"
          >
            <Cell
              mono
              className="order-5 col-span-2 text-wv-muted sm:order-none sm:col-span-1"
            >
              {formatDate(action.at)}
            </Cell>
            {showRule ? (
              <NameButton
                name={action.ruleName}
                onClick={() => onOpenRule(action.ruleId)}
                testId={testIds.field(`${ID}-${action.id}-rule`)}
                className="order-4 col-span-2 sm:order-none sm:col-span-1"
              />
            ) : null}
            <NameButton
              name={action.jobName ?? action.jobId}
              onClick={() => onOpenJob(action.jobId)}
              testId={testIds.field(`${ID}-${action.id}-job`)}
              className="order-1 sm:order-none"
            />
            <Cell
              title={shown === null ? kind : `${kind} ${shown}`}
              className="order-3 col-span-2 text-wv-secondary sm:order-none sm:col-span-1"
            >
              {kind}
              {shown === null ? null : (
                <span className="ml-2 font-wv-mono text-[12px] text-wv-fg">
                  {shown}
                </span>
              )}
            </Cell>
            <Cell
              className={cn("order-2 sm:order-none", resultTone(action.result))}
            >
              {t(`next.rules.result.${action.result}`)}
            </Cell>
          </GridRow>
        );
      })}
      {hasMore ? (
        <MoreButton id={ID} loading={loading} onMore={onMore} />
      ) : null}
    </div>
  );
}
