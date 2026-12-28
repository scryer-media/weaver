// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, type Ref } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { useReturnToRow, useTvPageFocus } from "@/next/components/tv-page";
import { testIds } from "@/next/testids";
import type { RuleTemplateId, UnknownName } from "./builder-model";
import { templateLabel } from "./rule-names";

export type RuleTemplateGalleryProps = {
  templates: readonly { id: RuleTemplateId | UnknownName }[];
  onPick: (id: RuleTemplateId | UnknownName) => void;
  /** Starts from nothing. */
  onBlank: () => void;
};

function Choice({
  label,
  onClick,
  testId,
  ref,
}: {
  label: string;
  onClick: () => void;
  testId: string;
  ref?: Ref<HTMLButtonElement>;
}) {
  return (
    <button
      ref={ref}
      type="button"
      onClick={onClick}
      data-testid={testId}
      className="flex min-h-[60px] w-full cursor-pointer items-center border border-wv-control bg-wv-input px-4 py-3 text-left text-[13.5px] font-medium [overflow-wrap:anywhere] text-wv-fg hover:border-wv-control-focus focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-wv-control-focus wv-touch:rounded-wv-card wv-touch:border-wv-card-edge wv-touch:bg-wv-card wv-touch:hover:bg-wv-row-hover [[data-weaver-android=tv]_&]:rounded-wv-card [[data-weaver-android=tv]_&]:border-wv-card-edge [[data-weaver-android=tv]_&]:bg-wv-card"
    >
      {label}
    </button>
  );
}

/** What a new rule can start from. */
export function RuleTemplateGallery({
  templates,
  onPick,
  onBlank,
}: RuleTemplateGalleryProps) {
  const t = useTranslate();
  const first = useRef<HTMLButtonElement>(null);
  useTvPageFocus(first);
  useReturnToRow(true);
  return (
    <div className="grid min-w-0 gap-3 px-4 py-[14px] sm:grid-cols-2 sm:px-6">
      <Choice
        ref={first}
        label={t("next.rules.template.blank")}
        onClick={onBlank}
        testId={testIds.field("rule-blank")}
      />
      {templates.map(({ id }) => (
        <Choice
          key={id}
          label={templateLabel(t, id)}
          onClick={() => onPick(id)}
          testId={testIds.option("rule-template", id)}
        />
      ))}
    </div>
  );
}
