// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { Card } from "@/next/components/cards";
import { testIds } from "@/next/testids";
import { labelOr } from "./rule-labels";

export type RuleTemplateGalleryProps = {
  templates: readonly { id: string }[];
  onPick: (id: string) => void;
};

/** The rules a new one can start from. */
export function RuleTemplateGallery({
  templates,
  onPick,
}: RuleTemplateGalleryProps) {
  const t = useTranslate();
  return (
    <div className="grid min-w-0 gap-3 px-4 py-[14px] sm:grid-cols-2 sm:px-6">
      {templates.map(({ id }) => (
        <Card key={id} className="mx-0 wv-touch:first:mt-0">
          <button
            type="button"
            onClick={() => onPick(id)}
            data-testid={testIds.option("rule-template", id)}
            className="flex min-h-[60px] w-full cursor-pointer items-center px-4 py-3 text-left text-[13.5px] font-medium [overflow-wrap:anywhere] text-wv-fg hover:bg-wv-row-hover focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-wv-control-focus"
          >
            {labelOr(t, `next.rules.template.${id}`, id)}
          </button>
        </Card>
      ))}
    </div>
  );
}
