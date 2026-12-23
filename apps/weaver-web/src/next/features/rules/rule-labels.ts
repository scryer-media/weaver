// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { ScriptJob } from "./builder-model";

/** The phrase for a key, or the raw name when no language has one. */
export function labelOr(t: Translate, key: string, raw: string): string {
  const label = t(key);
  return label === key ? raw : label;
}

/** What a field a condition reads is called. */
export function fieldLabel(
  t: Translate,
  section: string,
  name: string,
): string {
  return labelOr(t, `next.rules.field.${section.toLowerCase()}.${name}`, name);
}

/** What one of the values a field can have is called. */
export function choiceLabel(
  t: Translate,
  field: string,
  choice: string,
): string {
  return labelOr(t, `next.rules.choice.${field}.${choice}`, choice);
}

/** The name of the script job with an id, or the id once the job is gone. */
export function scriptJobName(
  scriptJobs: readonly ScriptJob[],
  id: string,
): string {
  return scriptJobs.find((job) => job.id === id)?.name ?? id;
}

/** What a head an output sets is called. */
export function headLabel(t: Translate, name: string): string {
  return labelOr(t, `next.rules.head.${name}`, name);
}
