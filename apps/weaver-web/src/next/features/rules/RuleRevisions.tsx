// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { Select } from "@/next/components/controls";
import { formatDate } from "@/next/data/format";
import type { Answer, RuleFormParts, RuleRevision } from "@/next/data/rules";
import type { RulesClient } from "@/next/data/rules-client";
import { testIds } from "@/next/testids";
import { emptyModel } from "./builder-model";
import { FailureLine, ListPlaceholder } from "./list-parts";
import { RuleEditor, type RuleEditorMode } from "./RuleEditor";
import { noFormLabel } from "./rule-labels";
import { failureText } from "./use-rules";

/** The texts a rule had, one at a time and none of them edited. */
export function RuleRevisions({
  api,
  ruleId,
  current,
  parts,
}: {
  api: RulesClient;
  ruleId: number;
  /** The number of the text in force. */
  current: number;
  parts: RuleFormParts;
}) {
  const t = useTranslate();
  const [chosen, setChosen] = useState(current);
  const [tab, setTab] = useState<RuleEditorMode>("BUILDER");
  // A revision never changes, so each is read once.
  const [read, setRead] = useState<
    ReadonlyMap<number, Answer<RuleRevision | null>>
  >(new Map());
  const held = read.get(chosen);
  const wanted = held === undefined || !held.ok;
  useEffect(() => {
    if (!wanted) {
      return;
    }
    let stands = true;
    void api.revision(ruleId, chosen).then((answer) => {
      if (stands) {
        setRead((known) => new Map(known).set(chosen, answer));
      }
    });
    return () => {
      stands = false;
    };
  }, [api, chosen, ruleId, wanted]);

  const oldest = Math.max(1, current - parts.keptRevisions + 1);
  const numbers = Array.from(
    { length: current - oldest + 1 },
    (_, back) => current - back,
  );
  const revision = held?.ok ? held.value : null;
  const model =
    revision !== null && "model" in revision.form ? revision.form.model : null;
  return (
    <div className="flex min-w-0 flex-col">
      <div className="flex flex-wrap items-center gap-4 px-4 py-[14px] sm:px-6">
        <Select
          label={t("next.rules.revision")}
          value={String(chosen)}
          options={numbers.map((number) => ({
            value: String(number),
            label: `${t("next.rules.revision")} ${number}`,
          }))}
          onChange={(value) => setChosen(Number(value))}
          testId={testIds.field("rule-revision")}
        />
        {revision === null ? null : (
          <span className="font-wv-mono text-[12px] text-wv-muted">
            {formatDate(revision.createdAt)}
          </span>
        )}
      </div>
      {held?.ok === false ? (
        <FailureLine text={failureText(t, held.failure)} />
      ) : revision === null ? (
        <ListPlaceholder
          id="rule-revision"
          empty={t("next.rules.revisionGone")}
          loading={held === undefined}
        />
      ) : (
        <RuleEditor
          key={chosen}
          mode={model === null ? "REGO" : "BUILDER"}
          tab={tab}
          onTab={setTab}
          onEditAsRego={() => {}}
          noForm={
            "missing" in revision.form
              ? noFormLabel(t, revision.form.missing)
              : null
          }
          schema={parts.schema}
          scriptJobs={parts.scriptJobs}
          model={model ?? emptyModel()}
          onModelChange={() => {}}
          source={revision.rego}
          onSourceChange={() => {}}
          diagnostics={[]}
          disabled
        />
      )}
    </div>
  );
}
