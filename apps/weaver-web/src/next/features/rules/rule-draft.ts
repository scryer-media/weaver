// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type {
  RuleDetail,
  RuleRefusal,
  RuleSaved,
  RuleSourceInput,
} from "../../data/rules.ts";
import { modelSource } from "../../data/rules.ts";
import { emptyModel, type BuilderModel } from "./builder-model.ts";
import type { RuleStanding } from "./rules-model.ts";

/** A rule while it is edited, against the one the server holds. */

export type RuleDraft = {
  name: string;
  maxActionsPerRun: number;
  graceSeconds: number;
  /** Whether the form or the text is what is edited, and saved. */
  mode: "BUILDER" | "REGO";
  model: BuilderModel;
  /** REGO: the text being edited. */
  source: string;
  /** The text the form stands for; null until the server wrote it for this form. */
  written: string | null;
};

/** What a new rule starts with. */
const NEW_RULE = { maxActionsPerRun: 50, graceSeconds: 0 };

export function newDraft(name: string, model: BuilderModel | null): RuleDraft {
  return {
    ...NEW_RULE,
    name,
    mode: "BUILDER",
    model: model ?? emptyModel(),
    source: "",
    written: null,
  };
}

export function draftOf({ rule, rego, form }: RuleDetail): RuleDraft {
  const { name, maxActionsPerRun, graceSeconds } = rule;
  const settings = { name, maxActionsPerRun, graceSeconds, source: rego };
  return "model" in form
    ? { ...settings, mode: "BUILDER", model: form.model, written: rego }
    : { ...settings, mode: "REGO", model: emptyModel(), written: null };
}

/** The form changed, so the text written for it no longer stands. */
export function withModel(draft: RuleDraft, model: BuilderModel): RuleDraft {
  return { ...draft, model, written: null };
}

/** Whether the form still says what the text does, so the form can be gone back to. */
export function hasForm(draft: RuleDraft): boolean {
  return draft.mode === "BUILDER" || draft.source === draft.written;
}

/** Edits the text the form stands for. */
export function asText(draft: RuleDraft): RuleDraft {
  return draft.written === null
    ? draft
    : { ...draft, mode: "REGO", source: draft.written };
}

/** Edits the form again; nothing changes once the text says something else. */
export function asForm(draft: RuleDraft): RuleDraft {
  return hasForm(draft) ? { ...draft, mode: "BUILDER" } : draft;
}

function sameModel(left: BuilderModel, right: BuilderModel): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

/** Whether saving stores a new text. */
export function textChanged(base: RuleDraft, draft: RuleDraft): boolean {
  if (base.mode !== draft.mode) {
    // The text the form wrote is a rule without a form once it is saved.
    return true;
  }
  return draft.mode === "REGO"
    ? base.source !== draft.source
    : !sameModel(base.model, draft.model);
}

export function limitsChanged(base: RuleDraft, draft: RuleDraft): boolean {
  return base.maxActionsPerRun !== draft.maxActionsPerRun;
}

export function nameChanged(base: RuleDraft, draft: RuleDraft): boolean {
  return base.name !== draft.name.trim();
}

export function draftChanged(base: RuleDraft, draft: RuleDraft): boolean {
  return (
    base.name !== draft.name ||
    limitsChanged(base, draft) ||
    textChanged(base, draft)
  );
}

/**
 * What the answer to a new rule's first save leads to. A rule that was made is
 * kept whatever was edited meanwhile; what was found in its text is about the
 * text that was sent.
 */
export type Creation =
  /** The page of the rule opens. */
  | { kind: "OPENED"; rule: RuleStanding }
  /** The edits made meanwhile go on, against the rule that was made. */
  | { kind: "EDITED_ON"; rule: RuleStanding }
  | { kind: "REFUSED"; refusal: RuleRefusal }
  /** It was refused, and edited since. */
  | { kind: "OUTDATED" };

export function creationOf(saved: RuleSaved, editedSince: boolean): Creation {
  if ("rule" in saved) {
    const { rule } = saved;
    return { kind: editedSince ? "EDITED_ON" : "OPENED", rule };
  }
  return editedSince
    ? { kind: "OUTDATED" }
    : { kind: "REFUSED", refusal: saved.refusal };
}

/** What is checked, tried and saved; null while the form has an unfinished row. */
export function sourceOf(draft: RuleDraft): RuleSourceInput | null {
  return draft.mode === "REGO"
    ? { rego: draft.source }
    : modelSource(draft.model);
}
