// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "@/next/components/controls";
import { Tabs } from "@/next/components/Tabs";
import { testIds } from "@/next/testids";
import type { BuilderModel, BuilderSchema, ScriptJob } from "./builder-model";
import { LazyRegoEditor } from "./LazyRegoEditor";
import type { RegoDiagnostic } from "./RegoEditor";
import { RuleBuilderForm, type RuleBuilderFormProps } from "./RuleBuilderForm";

export type RuleEditorMode = "BUILDER" | "REGO";

export type RuleEditorProps = {
  mode: RuleEditorMode;
  onModeChange: (mode: RuleEditorMode) => void;
  /** False for a rule that was written or edited as Rego: it has no form. */
  builderAvailable: boolean;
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
  onModeChange,
  builderAvailable,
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
  const [tab, setTab] = useState<RuleEditorMode>(mode);
  const shown = builderAvailable ? tab : "REGO";
  const select = (next: RuleEditorMode) => {
    setTab(next);
    // The form is edited in BUILDER mode only; the parent may refuse to go back.
    if (next === "BUILDER" && mode === "REGO") {
      onModeChange("BUILDER");
    }
  };

  return (
    <div className="flex min-w-0 flex-col">
      <Tabs
        tabs={[
          {
            id: "BUILDER",
            label: t("next.rules.editor.builder"),
            disabled: !builderAvailable,
          },
          { id: "REGO", label: t("next.rules.editor.rego") },
        ]}
        active={shown}
        onSelect={select}
        testId="rule-editor"
      />
      {shown === "BUILDER" ? (
        <RuleBuilderForm
          schema={schema}
          scriptJobs={scriptJobs}
          model={model}
          onChange={onModelChange}
          disabled={disabled || mode === "REGO"}
          serverProblems={serverProblems}
        />
      ) : (
        <div className="flex min-w-0 flex-col gap-3 px-4 py-[14px] sm:px-6">
          {mode === "BUILDER" ? (
            <SecondaryButton
              icon="edit"
              className="self-start"
              disabled={disabled}
              onClick={() => onModeChange("REGO")}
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
