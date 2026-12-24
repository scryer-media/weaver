// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { formatSize } from "@/next/data/format";
import type {
  RuleEntry,
  RuleOutputName,
  RuleTemplateId,
  ScriptJob,
} from "./builder-model";
import {
  actionValueLabel,
  type FormMissing,
  type JudgeFailure,
  type OutputProblem,
  type RuleAction,
} from "./rules-model";

/** The phrase for a key, or the raw name when no language has one. */
function labelOr(t: Translate, key: string, raw: string): string {
  const label = t(key);
  return label === key ? raw : label;
}

/** What a field a condition reads is called. */
export function fieldLabel(t: Translate, { section, name }: RuleEntry): string {
  // Its text in Rego, which the keys are made of.
  const raw = name.toLowerCase();
  return labelOr(t, `next.rules.field.${section.toLowerCase()}.${raw}`, raw);
}

/** What a rule to start from is called. */
export function templateLabel(t: Translate, id: RuleTemplateId): string {
  switch (id) {
    case "TAG_PRIVATE":
      return t("next.rules.template.tag-private");
    case "LIMIT_UPLOAD_AFTER_RATIO":
      return t("next.rules.template.limit-upload-after-ratio");
    case "STOP_IDLE_SEEDS":
      return t("next.rules.template.stop-idle-seeds");
    case "PAUSE_STALLED":
      return t("next.rules.template.pause-stalled");
    case "TAG_FAILED_UPLOADS":
      return t("next.rules.template.tag-failed-uploads");
    default: {
      const unhandled: never = id;
      return unhandled;
    }
  }
}

/** What one of the values a field can have is called. */
export function choiceLabel(
  t: Translate,
  { name }: RuleEntry,
  choice: string,
): string {
  return labelOr(
    t,
    `next.rules.choice.${name.toLowerCase()}.${choice}`,
    choice,
  );
}

/** The name of the script job with an id, or the id once the job is gone. */
export function scriptJobName(
  scriptJobs: readonly ScriptJob[],
  id: string,
): string {
  return scriptJobs.find((job) => job.id === id)?.name ?? id;
}

/** What a head an output sets is called. */
export function headLabel(t: Translate, name: RuleOutputName): string {
  switch (name) {
    case "ADD_TAGS":
      return t("next.rules.action.ADD_TAG");
    case "REMOVE_TAGS":
      return t("next.rules.action.REMOVE_TAG");
    case "SET_UPLOAD_LIMIT":
    case "SET_DOWNLOAD_LIMIT":
    case "PAUSE":
    case "RESUME":
    case "STOP_SEEDING":
    case "RUN_SCRIPT":
      return t(`next.rules.action.${name}`);
    default: {
      const unhandled: never = name;
      return unhandled;
    }
  }
}

/** What an action was done with, or null for one that takes no value. */
export function actionValueText(
  t: Translate,
  scriptJobs: readonly ScriptJob[],
  action: Pick<RuleAction, "kind" | "value">,
): string | null {
  const value = actionValueLabel(action);
  if (value === null) {
    return null;
  }
  if ("key" in value) {
    return t(value.key);
  }
  return "text" in value
    ? value.text
    : scriptJobName(scriptJobs, value.scriptJob);
}

/** Why the server did not take a value a rule set. */
function outputProblemLabel(t: Translate, problem: OutputProblem): string {
  switch (problem) {
    case "WRONG_KIND":
    case "REFUSED":
      return t(`next.rules.outputProblem.${problem}`);
    case "NEGATIVE":
    case "NOT_WHOLE":
    case "TOO_LARGE":
    case "TOO_LONG":
    case "TOO_MANY":
      return t(`next.rules.builder.problem.${problem}`);
    default: {
      const unhandled: never = problem;
      return unhandled;
    }
  }
}

/** Why a rule could not be judged, with the action or the sizes it is about. */
export function failureLabel(t: Translate, failure: JudgeFailure): string {
  const { kind, output, outputProblem, sizeBytes, limitBytes } = failure;
  return [
    t(`next.rules.try.failed.${kind}`),
    output === null ? null : headLabel(t, output),
    outputProblem === null ? null : outputProblemLabel(t, outputProblem),
    sizeBytes === null || limitBytes === null
      ? null
      : `${formatSize(sizeBytes)} / ${formatSize(limitBytes)}`,
  ]
    .filter((part) => part !== null)
    .join(" · ");
}

/** Why a rule has no form. */
export function noFormLabel(t: Translate, missing: FormMissing): string {
  switch (missing) {
    case "WRITTEN_AS_TEXT":
      return t("next.rules.noForm.writtenAsText");
    case "UNKNOWN_VERSION":
      return t("next.rules.noForm.unknownVersion");
    case "TOO_LARGE":
      return t("next.refusal.RULE_FORM_TOO_LARGE");
    case "TRUNCATED":
    case "UNKNOWN_CODE":
    case "NOT_TEXT":
    case "TRAILING":
      return t("next.rules.noForm.unreadable");
    default: {
      const unhandled: never = missing;
      return unhandled;
    }
  }
}
