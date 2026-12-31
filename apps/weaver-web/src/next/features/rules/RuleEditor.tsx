// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "@/next/components/controls";
import { PanelTabs } from "@/next/components/panel-tabs";
import { testIds } from "@/next/testids";
import type { BuilderModel, BuilderSchema, ScriptJob } from "./builder-model";
import { LazyRegoEditor } from "./LazyRegoEditor";
import { RuleBuilderForm, type RuleBuilderFormProps } from "./RuleBuilderForm";
import type { RegoDiagnostic } from "./rules-model";

export type RuleEditorMode = "BUILDER" | "REGO";

export type RuleEditorProps = {
  /** What is edited, and saved. */
  mode: RuleEditorMode;
  /** What shows; the text alone in REGO mode. */
  tab: RuleEditorMode;
  onTab: (tab: RuleEditorMode) => void;
  onEditAsRego: () => void;
  /** Why the rule cannot be shown as a form; null when it can. */
  noForm: string | null;
  schema: BuilderSchema;
  scriptJobs: readonly ScriptJob[];
  model: BuilderModel;
  onModelChange: (model: BuilderModel) => void;
  serverProblems?: RuleBuilderFormProps["serverProblems"];
  /**
   * In BUILDER mode the source the server wrote for the current model, shown
   * read-only under the REGO tab. In REGO mode the editable source.
   */
  source: string;
  onSourceChange: (source: string) => void;
  diagnostics: readonly RegoDiagnostic[];
  disabled?: boolean;
};

/** One rule, as a form or as the Rego it stands for. */
export function RuleEditor({
  mode,
  tab,
  onTab,
  onEditAsRego,
  noForm,
  schema,
  scriptJobs,
  model,
  onModelChange,
  serverProblems,
  source,
  onSourceChange,
  diagnostics,
  disabled = false,
}: RuleEditorProps) {
  const t = useTranslate();
  const shown = mode === "REGO" ? "REGO" : tab;

  return (
    <div className="flex min-w-0 flex-col">
      <PanelTabs
        tabs={[
          {
            id: "BUILDER",
            label: t("next.rules.editor.builder"),
            disabled: noForm !== null,
          },
          { id: "REGO", label: t("next.rules.editor.rego") },
        ]}
        active={shown}
        onSelect={onTab}
        testId="rule-editor"
        right={
          noForm === null ? undefined : (
            <span
              data-testid={testIds.fieldValue("rule-no-form")}
              className="text-[12px] text-wv-muted"
            >
              {noForm}
            </span>
          )
        }
      />
      {shown === "BUILDER" ? (
        <RuleBuilderForm
          schema={schema}
          scriptJobs={scriptJobs}
          model={model}
          onChange={onModelChange}
          disabled={disabled}
          serverProblems={serverProblems}
        />
      ) : (
        <div className="flex min-w-0 flex-col gap-3 px-4 py-[14px] sm:px-6">
          {mode === "BUILDER" && !disabled ? (
            <SecondaryButton
              icon="edit"
              className="self-start"
              onClick={onEditAsRego}
              testId={testIds.field("rule-edit-as-rego")}
            >
              {t("next.rules.editor.editAsRego")}
            </SecondaryButton>
          ) : null}
          <LazyRegoEditor
            value={source}
            onChange={onSourceChange}
            diagnostics={diagnostics}
            readOnly={disabled || mode === "BUILDER"}
            testId={testIds.field("rule-source")}
          />
        </div>
      )}
    </div>
  );
}
