// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { StateChip, Tag } from "@/next/components/chrome";
import { useTvPageFocus } from "@/next/components/tv-page";
import {
  NumberField,
  SecondaryButton,
  TextField,
} from "@/next/components/controls";
import { formatCount, formatDate } from "@/next/data/format";
import {
  NOTHING_REFUSED,
  ruleDraftFate,
  type Answer,
  type RequestFailure,
  type RuleFormParts,
  type RuleRefusal,
  type RuleSourceInput,
} from "@/next/data/rules";
import type { RulesClient } from "@/next/data/rules-client";
import {
  PanelControls,
  SettingsBlocks,
  usePanelState,
  type SettingsBlock,
} from "@/next/pages/settings/framework";
import { testIds } from "@/next/testids";
import { conditionProblems, isComplete, outputProblems } from "./builder-model";
import { FailureLine } from "./list-parts";
import {
  asForm,
  asText,
  creationOf,
  draftChanged,
  hasForm,
  limitsChanged,
  nameChanged,
  sourceOf,
  textChanged,
  withModel,
  type RuleDraft,
} from "./rule-draft";
import { failureLabel } from "./rule-labels";
import { RuleEditor, type RuleEditorMode } from "./RuleEditor";
import { RuleEnableDialog, RuleModeControl } from "./RuleModeControl";
import { RuleTryResult } from "./RuleTryResult";
import type { RuleStanding, TryOutcome } from "./rules-model";
import { failureText, useRuleMode } from "./use-rules";

export type RuleEditingProps = {
  api: RulesClient;
  parts: RuleFormParts;
  /** The rule as it is stored, or null for a new one. */
  stored: { base: RuleDraft; revision: number } | null;
  /** What a new rule starts as; for a stored one, what it is. */
  start: RuleDraft;
  /** Why the stored rule has no form. */
  noForm: string | null;
  /** How the rule stands now; null for a new one. */
  standing: RuleStanding | null;
  onStanding: (standing: RuleStanding) => void;
  onCreated: (standing: RuleStanding) => void;
  /** Whether this shows; the edits outlast a look at another view. */
  shown: boolean;
  /** Reads how the rule stands again. */
  onRefresh: () => void;
  /** Reads the rule again and drops the edits. */
  onReload: () => void;
  /** Whether the rule was saved for the first time just before this showed. */
  justCreated?: boolean;
};

/** A line in the status bar. */
type Note = { text: string; failed: boolean };

const NUMBER = /^[1-9]\d*$/;

/** The most a run may be allowed: what the API's numbers hold. */
const MOST_ACTIONS = 2_147_483_647;

/** One rule's settings, its form or text, and a try of it. */
export function RuleEditing({
  api,
  parts,
  stored,
  start,
  noForm,
  standing: given,
  onStanding: onGivenStanding,
  onCreated,
  shown,
  onRefresh: onGivenRefresh,
  onReload: onGivenReload,
  justCreated = false,
}: RuleEditingProps) {
  const t = useTranslate();
  const [base, setBase] = useState(stored?.base ?? null);
  const [revision, setRevision] = useState(stored?.revision ?? null);
  const [draft, setDraft] = useState(start);
  // The rule a new one became while it was edited on. Its page opens once the
  // edits are saved or dropped.
  const [created, setCreated] = useState<RuleStanding | null>(null);
  const standing = given ?? created;
  const onStanding = (rule: RuleStanding) => {
    if (given === null) {
      setCreated(rule);
    }
    onGivenStanding(rule);
  };
  const onRefresh = async () => {
    if (created === null) {
      onGivenRefresh();
      return;
    }
    const answer = await api.standing(created.id);
    if (answer.ok) {
      setCreated(answer.value);
    }
  };
  const onReload = () => {
    if (created === null) {
      onGivenReload();
    } else {
      onCreated(created);
    }
  };
  const [tab, setTab] = useState<RuleEditorMode>("BUILDER");
  const [refusal, setRefusal] = useState<RuleRefusal | null>(null);
  const [nameMissing, setNameMissing] = useState(false);
  const [note, setNote] = useState<Note | null>(null);
  const [busy, setBusy] = useState(false);
  const [jobId, setJobId] = useState("");
  const [outcome, setOutcome] = useState<TryOutcome | null>(null);
  // An answer is about the rule as it was sent, not as it was edited since.
  const edits = useRef(0);
  // A rule starts on its name. One just created starts where Save was: its page
  // took the place of the form, and Check is what there is to press there now.
  const nameField = useRef<HTMLInputElement>(null);
  const checkButton = useRef<HTMLButtonElement>(null);
  const [first] = useState(() => (justCreated ? checkButton : nameField));
  useTvPageFocus(first);

  const failed = (failure: RequestFailure) =>
    setNote({ text: failureText(t, failure), failed: true });
  const ruleMode = useRuleMode({
    api,
    requests: api.standingMode,
    onRule: onStanding,
    onFailure: failed,
  });

  const edit = (change: (current: RuleDraft) => RuleDraft) => {
    edits.current += 1;
    setDraft(change);
    setNote(null);
  };
  /** An edit of what the rule says, which makes what was found in it stale. */
  const editText = (change: (current: RuleDraft) => RuleDraft) => {
    edit(change);
    setRefusal(null);
    setOutcome(null);
  };

  /** What to send; null, with the rows at fault marked, while the form is not whole. */
  const ready = (): RuleSourceInput | null => {
    if (draft.mode === "BUILDER" && !isComplete(draft.model, parts.schema)) {
      setRefusal({
        ...NOTHING_REFUSED,
        conditions: conditionProblems(draft.model, parts.schema),
        outputs: outputProblems(draft.model, parts.schema),
      });
      setTab("BUILDER");
      setNote({ text: t("next.refusal.RULE_FORM_REFUSED"), failed: true });
      return null;
    }
    return sourceOf(draft);
  };

  const refuse = (found: RuleRefusal) => {
    setRefusal(found);
    const inText = found.diagnostics.length > 0;
    setNote({
      text: t(
        inText ? "next.refusal.RULE_REFUSED" : "next.refusal.RULE_FORM_REFUSED",
      ),
      failed: true,
    });
    setTab(inText ? "REGO" : "BUILDER");
  };

  /**
   * Runs one request that changes nothing; what it answers is dropped once the
   * rule was edited.
   */
  const ask = async <T,>(
    request: Promise<Answer<T>>,
    then: (value: T) => void,
  ) => {
    const sent = edits.current;
    setBusy(true);
    setNote(null);
    const answer = await request;
    setBusy(false);
    if (sent !== edits.current) {
      return;
    }
    if (answer.ok) {
      then(answer.value);
    } else {
      failed(answer.failure);
    }
  };

  /** Checks the rule; the form's text comes with the answer. */
  const check = (then: () => void) => {
    const source = ready();
    if (source === null) {
      return;
    }
    void ask(api.check(source), ({ rego, refusal: found }) => {
      if (draft.mode === "BUILDER" && rego !== null) {
        setDraft((current) => ({ ...current, written: rego }));
      }
      if (found === null) {
        setRefusal(null);
        then();
      } else {
        refuse(found);
      }
    });
  };

  const show = (next: RuleEditorMode) => {
    if (next === "BUILDER") {
      setDraft(asForm);
      setTab("BUILDER");
    } else if (draft.mode === "REGO" || draft.written !== null) {
      setTab("REGO");
    } else {
      check(() => setTab("REGO"));
    }
  };

  const create = async (source: RuleSourceInput) => {
    const { maxActionsPerRun, graceSeconds } = draft;
    const name = draft.name.trim();
    const sent = edits.current;
    setBusy(true);
    setNote(null);
    const answer = await api.create({
      name,
      source,
      maxActionsPerRun,
      graceSeconds,
    });
    setBusy(false);
    if (!answer.ok) {
      failed(answer.failure);
      return;
    }
    const creation = creationOf(answer.value, sent !== edits.current);
    switch (creation.kind) {
      case "OPENED":
        onCreated(creation.rule);
        break;
      case "EDITED_ON":
        setCreated(creation.rule);
        setRevision(creation.rule.revision);
        setBase({ ...draft, name: creation.rule.name });
        break;
      case "REFUSED":
        refuse(creation.refusal);
        break;
      case "OUTDATED":
        break;
      default: {
        const unhandled: never = creation;
        return unhandled;
      }
    }
  };

  /** Sends what changed, one part after another, and keeps what was taken. */
  const store = async (id: number, expected: number, from: RuleDraft) => {
    setBusy(true);
    setNote(null);
    const sent = edits.current;
    let held = from;
    let last = standing;
    const take = (rule: RuleStanding, taken: Partial<RuleDraft>) => {
      held = { ...held, ...taken };
      last = rule;
      setBase(held);
      setRevision(rule.revision);
      onStanding(rule);
    };
    const run = async (): Promise<RequestFailure | null> => {
      if (textChanged(held, draft)) {
        const source = ready();
        if (source === null) {
          return null;
        }
        const saved = await api.save(id, expected, source);
        if (!saved.ok) {
          return saved.failure;
        }
        if ("refusal" in saved.value) {
          if (sent === edits.current) {
            refuse(saved.value.refusal);
          }
          return null;
        }
        const { mode, model, source: text, written } = draft;
        take(saved.value.rule, { mode, model, source: text, written });
        setRefusal(null);
      }
      if (limitsChanged(held, draft)) {
        const { maxActionsPerRun, graceSeconds } = draft;
        const set = await api.setLimits(id, maxActionsPerRun, graceSeconds);
        if (!set.ok) {
          return set.failure;
        }
        take(set.value, { maxActionsPerRun });
      }
      if (nameChanged(held, draft)) {
        const renamed = await api.rename(id, draft.name.trim());
        if (!renamed.ok) {
          return renamed.failure;
        }
        take(renamed.value, { name: renamed.value.name });
      }
      if (sent === edits.current) {
        setDraft((current) => ({ ...current, name: held.name }));
        if (given === null && last !== null) {
          onCreated(last);
        }
      }
      return null;
    };
    const failure = await run();
    setBusy(false);
    if (failure !== null) {
      failed(failure);
      if (failure.kind === "ERROR" && failure.code === "RULE_REVISION_MOVED") {
        void onRefresh();
      }
    }
  };

  const save = () => {
    if (draft.name.trim() === "") {
      setNameMissing(true);
      return;
    }
    if (standing === null || base === null || revision === null) {
      const source = ready();
      if (source !== null) {
        void create(source);
      }
      return;
    }
    void store(standing.id, revision, base);
  };

  const tryIt = () => {
    const source = ready();
    if (source === null) {
      return;
    }
    void ask(api.tryOn(source, Number(jobId)), (tried) => {
      setOutcome(tried.outcome);
      if (tried.refusal !== null) {
        refuse(tried.refusal);
      }
    });
  };

  const dirty = base === null || draftChanged(base, draft);
  usePanelState({
    dirty,
    edited: draftChanged(base ?? start, draft),
    fate: ruleDraftFate,
    busy,
    status: note?.text ?? null,
    failed: note?.failed ?? false,
    save,
    revert: () => {
      editText(() => base ?? start);
      setNameMissing(false);
      setTab("BUILDER");
      if (created !== null) {
        onCreated(created);
      }
    },
  });

  const moved =
    !busy &&
    standing !== null &&
    revision !== null &&
    standing.revision > revision;
  const canTry = NUMBER.test(jobId) && Number.isSafeInteger(Number(jobId));
  // The stored text's own problems stand until it is edited.
  const diagnostics =
    refusal?.diagnostics ??
    (base !== null && !textChanged(base, draft)
      ? (standing?.diagnostics ?? [])
      : []);
  const formNote = hasForm(draft)
    ? null
    : (noForm ?? t("next.rules.noForm.writtenAsText"));

  const blocks: (SettingsBlock | null)[] = [
    {
      kind: "section",
      id: "rule",
      title: t("next.rules.column.rule"),
      fields: [
        {
          id: "rule-name",
          label: t("table.name"),
          control: {
            kind: "custom",
            control: (
              <div className="flex min-w-0 flex-col gap-1">
                <TextField
                  ref={nameField}
                  label={t("table.name")}
                  mono={false}
                  value={draft.name}
                  onChange={(name) => {
                    edit((current) => ({ ...current, name }));
                    setNameMissing(false);
                  }}
                  className="w-full sm:w-[320px]"
                  testId={testIds.field("rule-name")}
                />
                {nameMissing ? (
                  <span role="alert" className="text-[12px] text-wv-error-text">
                    {t("next.rules.builder.problem.EMPTY")}
                  </span>
                ) : null}
              </div>
            ),
          },
        },
        {
          id: "rule-actions-per-run",
          label: t("next.rules.actionsPerRun"),
          control: {
            kind: "custom",
            control: (
              <NumberField
                label={t("next.rules.actionsPerRun")}
                value={draft.maxActionsPerRun}
                min={1}
                max={MOST_ACTIONS}
                onChange={(maxActionsPerRun) =>
                  edit((current) => ({ ...current, maxActionsPerRun }))
                }
                testId={testIds.field("rule-actions-per-run")}
              />
            ),
          },
        },
        ...(standing === null
          ? []
          : [
              {
                id: "rule-mode",
                label: t("next.rules.mode.label"),
                control: {
                  kind: "custom" as const,
                  control: (
                    <span className="flex flex-wrap items-center justify-end gap-2">
                      {standing.mode === "DRY_RUN" &&
                      standing.dryRunReason !== null ? (
                        <Tag>
                          {t(
                            `next.rules.dryRunReason.${standing.dryRunReason}`,
                          )}
                        </Tag>
                      ) : null}
                      <RuleModeControl
                        ruleId={standing.id}
                        mode={standing.mode}
                        onChoose={(mode) =>
                          void ruleMode.choose(standing.id, mode)
                        }
                        disabled={ruleMode.busy}
                      />
                    </span>
                  ),
                },
              },
              {
                id: "rule-health",
                label: t("next.networking.egress.health"),
                control: {
                  kind: "custom" as const,
                  control: (
                    <span className="flex flex-wrap items-center justify-end gap-x-4 gap-y-1 text-[12.5px] text-wv-secondary">
                      {standing.failure === null ? null : (
                        <span className="text-wv-error-text">
                          {failureLabel(t, standing.failure)}
                        </span>
                      )}
                      <StateChip
                        label={[
                          t(`next.rules.health.${standing.health}`),
                          ...(standing.failingCount === 0
                            ? []
                            : [formatCount(standing.failingCount)]),
                        ].join(" ")}
                        tone={standing.health === "HEALTHY" ? "ok" : "bad"}
                        testId={testIds.fieldValue("rule-health")}
                      />
                    </span>
                  ),
                },
              },
              ...(standing.held.length === 0
                ? []
                : [
                    {
                      id: "rule-held",
                      label: t("next.rules.list.held"),
                      control: {
                        kind: "static" as const,
                        value: standing.held
                          .map(
                            ({ reason, count }) =>
                              `${t(`next.rules.reason.${reason}`)} ${formatCount(count)}`,
                          )
                          .join(" · "),
                      },
                    },
                  ]),
              {
                id: "rule-last-action",
                label: t("next.rules.list.lastAction"),
                control: {
                  kind: "static" as const,
                  value: formatDate(standing.lastActionAt),
                },
              },
            ]),
      ],
    },
    {
      kind: "custom",
      id: "rule-text",
      title: t("next.rules.definition"),
      searchText: "",
      body: (
        <>
          {refusal === null || refusal.whole === null ? null : (
            <FailureLine
              text={t(`next.rules.builder.problem.${refusal.whole}`)}
            />
          )}
          <RuleEditor
            mode={draft.mode}
            tab={tab}
            onTab={show}
            onEditAsRego={() => editText(asText)}
            noForm={formNote}
            schema={parts.schema}
            scriptJobs={parts.scriptJobs}
            model={draft.model}
            onModelChange={(model) =>
              editText((current) => withModel(current, model))
            }
            serverProblems={refusal ?? undefined}
            source={
              draft.mode === "REGO" ? draft.source : (draft.written ?? "")
            }
            onSourceChange={(source) =>
              editText((current) => ({ ...current, source }))
            }
            diagnostics={diagnostics}
          />
        </>
      ),
    },
    {
      kind: "custom",
      id: "rule-try",
      title: t("next.rules.try.run"),
      searchText: "",
      body: (
        <>
          <div className="flex flex-wrap items-center gap-2 px-4 py-[14px] sm:px-6">
            <TextField
              label={t("next.rules.try.jobId")}
              placeholder={t("next.rules.try.jobId")}
              inputMode="numeric"
              value={jobId}
              onChange={(value) => {
                setJobId(value.trim());
                setOutcome(null);
              }}
              className="w-[180px]"
              testId={testIds.field("rule-try-job")}
            />
            <SecondaryButton
              icon="test"
              disabled={busy || !canTry}
              onClick={tryIt}
              testId={testIds.field("rule-try-run")}
            >
              {t("next.rules.try.run")}
            </SecondaryButton>
          </div>
          <RuleTryResult outcome={outcome} scriptJobs={parts.scriptJobs} />
        </>
      ),
    },
  ];

  return (
    <>
      {shown ? (
        <PanelControls>
          <SecondaryButton
            ref={checkButton}
            icon="test"
            disabled={busy}
            onClick={() =>
              check(() =>
                setNote({ text: t("next.rules.checked"), failed: false }),
              )
            }
            testId={testIds.field("rule-check")}
          >
            {t("next.rules.check")}
          </SecondaryButton>
        </PanelControls>
      ) : null}
      {moved ? (
        <div className="flex flex-wrap items-center gap-3 border-b border-wv-hairline px-4 py-[13px] sm:px-6">
          <span
            role="alert"
            data-testid={testIds.field("rule-moved")}
            className="text-[13px] text-wv-error-text"
          >
            {t("next.refusal.RULE_REVISION_MOVED")}
          </span>
          <SecondaryButton
            icon="refresh"
            size="compact"
            onClick={onReload}
            testId={testIds.field("rule-reload")}
          >
            {t("next.rules.reload")}
          </SecondaryButton>
        </div>
      ) : null}
      <SettingsBlocks blocks={blocks} />
      <RuleEnableDialog
        counts={ruleMode.enabling?.counts ?? null}
        problem={
          ruleMode.enabling?.problem == null
            ? null
            : failureText(t, ruleMode.enabling.problem)
        }
        busy={ruleMode.busy}
        onConfirm={() => void ruleMode.confirm()}
        onCancel={ruleMode.cancel}
      />
    </>
  );
}
