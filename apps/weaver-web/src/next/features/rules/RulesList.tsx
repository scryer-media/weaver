// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { remoteFirst } from "@/lib/android-focus";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { TouchFact } from "@/next/components/cards";
import { StateChip, Tag } from "@/next/components/chrome";
import { PrimaryButton } from "@/next/components/controls";
import { Icon } from "@/next/components/icons";
import { Menu, MenuItem } from "@/next/components/Menu";
import { ListRow, RowIconButton } from "@/next/components/rows";
import { EM_DASH, formatCount, formatDate } from "@/next/data/format";
import { testIds } from "@/next/testids";
import type { RuleTemplateId, UnknownName } from "./builder-model";
import { ListPlaceholder } from "./list-parts";
import { templateLabel } from "./rule-names";
import { RuleModeControl } from "./RuleModeControl";
import type { RuleMode, RuleSummary } from "./rules-model";

export type RulesListProps = {
  rules: readonly RuleSummary[];
  onOpen: (id: number) => void;
  /** What a new rule can start from; null until they are read. */
  templates: readonly { id: RuleTemplateId | UnknownName }[] | null;
  /** Starts a rule from a template, or from nothing. */
  onCreate: (template: RuleTemplateId | UnknownName | null) => void;
  /** The list of templates was opened. */
  onTemplates: () => void;
  onMove: (id: number, toIndex: number) => void;
  onMode: (id: number, mode: RuleMode) => void;
  onDelete: (rule: RuleSummary) => void;
  disabled?: boolean;
};

/** The rules in the order they run. */
export function RulesList({
  rules,
  onOpen,
  templates,
  onCreate,
  onTemplates,
  onMove,
  onMode,
  onDelete,
  disabled = false,
}: RulesListProps) {
  const t = useTranslate();
  const [choosing, setChoosing] = useState(false);
  const start = (template: RuleTemplateId | UnknownName | null) => {
    setChoosing(false);
    onCreate(template);
  };
  return (
    <div className="flex min-w-0 flex-col">
      {rules.length === 0 ? (
        <ListPlaceholder
          id="rules"
          empty={t("next.rules.list.none")}
          loading={false}
        />
      ) : null}
      <div {...(rules.length > 0 ? remoteFirst : {})} className="flex flex-col">
        {rules.map((rule, index) => (
          <ListRow
            key={rule.id}
            testId={testIds.row("rules", String(rule.id))}
            onClick={() => onOpen(rule.id)}
            // With a lead the row is not a button itself, so it can hold some.
            lead={null}
            left={
              <span className="flex min-w-0 flex-[1_1_200px] flex-wrap items-center gap-2">
                <span
                  className="min-w-0 truncate text-[13.5px] font-medium text-wv-fg"
                  title={rule.name}
                >
                  {rule.name}
                </span>
                <StateChip
                  label={t(`next.rules.health.${rule.health}`)}
                  tone={rule.health === "HEALTHY" ? "ok" : "bad"}
                  testId={testIds.fieldValue(`rule-${rule.id}-health`)}
                />
                {rule.mode === "DRY_RUN" && rule.dryRunReason !== null ? (
                  <Tag>{t(`next.rules.dryRunReason.${rule.dryRunReason}`)}</Tag>
                ) : null}
              </span>
            }
            rightClassName="min-w-0 max-w-full flex-initial flex-wrap gap-x-5 gap-y-1 font-wv-mono text-[12px] text-wv-secondary"
            right={
              <>
                <TouchFact
                  label={t("next.rules.list.matches")}
                  value={formatCount(rule.matchCount)}
                />
                {rule.heldCount > 0 ? (
                  <TouchFact
                    label={t("next.rules.list.held")}
                    value={formatCount(rule.heldCount)}
                  />
                ) : null}
                {rule.failingCount > 0 ? (
                  <TouchFact
                    label={t("next.rules.list.failing")}
                    value={formatCount(rule.failingCount)}
                  />
                ) : null}
                <TouchFact
                  label={t("next.rules.list.lastAction")}
                  value={
                    rule.lastActionAt === null
                      ? EM_DASH
                      : formatDate(rule.lastActionAt)
                  }
                />
                <span
                  role="presentation"
                  className="flex-none"
                  // Choosing a mode does not open the rule.
                  onClick={(event) => event.stopPropagation()}
                  onKeyDown={(event) => event.stopPropagation()}
                >
                  <RuleModeControl
                    ruleId={rule.id}
                    mode={rule.mode}
                    onChoose={(mode) => onMode(rule.id, mode)}
                    disabled={disabled}
                  />
                </span>
                <span className="flex flex-none items-center gap-1 wv-touch:gap-4">
                  <RowIconButton
                    icon="moveUp"
                    label={t("next.postProcessing.moveUp")}
                    disabled={disabled || index === 0}
                    onClick={() => onMove(rule.id, index - 1)}
                    testId={testIds.field(`rule-${rule.id}-moveUp`)}
                  />
                  <RowIconButton
                    icon="moveDown"
                    label={t("next.postProcessing.moveDown")}
                    disabled={disabled || index === rules.length - 1}
                    onClick={() => onMove(rule.id, index + 1)}
                    testId={testIds.field(`rule-${rule.id}-moveDown`)}
                  />
                  <RowIconButton
                    icon="remove"
                    danger
                    label={t("next.rules.delete")}
                    disabled={disabled}
                    onClick={() => onDelete(rule)}
                    testId={testIds.field(`rule-${rule.id}-delete`)}
                  />
                </span>
              </>
            }
          />
        ))}
      </div>
      {/* Centred and primary, as the add under every settings table is. */}
      <div className="flex justify-center px-4 py-3 sm:px-6">
        {/* Split: a blank rule at once, or one of the templates from its menu. */}
        <div className="relative flex">
          <PrimaryButton
            icon="add"
            disabled={disabled}
            onClick={() => start(null)}
            testId={testIds.tableAdd("rules")}
          >
            {t("next.rules.list.add")}
          </PrimaryButton>
          <button
            type="button"
            data-wv-menu-trigger=""
            data-testid={testIds.field("rule-templates")}
            aria-haspopup="menu"
            aria-expanded={choosing}
            aria-label={t("next.rules.list.templates")}
            disabled={disabled}
            onClick={() => {
              if (!choosing) {
                onTemplates();
              }
              setChoosing((previous) => !previous);
            }}
            className={cn(
              "ml-px flex h-[34px] cursor-pointer items-center px-[9px] wv-touch:h-12 wv-touch:rounded-r-wv-control wv-touch:px-3",
              disabled
                ? "cursor-default bg-wv-button text-wv-disabled"
                : "bg-wv-accent text-wv-on-accent hover:bg-wv-accent-hover",
            )}
          >
            <Icon name="dropdown" size={14} />
          </button>
          <Menu
            open={choosing}
            onDismiss={() => setChoosing(false)}
            label={t("next.rules.list.templates")}
            className="top-[calc(100%+4px)] left-0 w-max min-w-full"
            testId={testIds.field("rule-templates-menu")}
          >
            <MenuItem
              action
              onSelect={() => start(null)}
              testId={testIds.field("rule-blank")}
            >
              {t("next.rules.template.blank")}
            </MenuItem>
            {(templates ?? []).map(({ id }) => (
              <MenuItem
                key={id}
                action
                onSelect={() => start(id)}
                testId={testIds.option("rule-template", id)}
              >
                {templateLabel(t, id)}
              </MenuItem>
            ))}
          </Menu>
        </div>
      </div>
    </div>
  );
}
