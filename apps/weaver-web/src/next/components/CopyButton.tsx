// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "./controls";
import { onTv } from "./tv-frame";

/** Copies `value`, and says whether it did. The TV app has nowhere to paste. */
export function CopyButton({
  value,
  label,
  testId,
}: {
  value: string;
  label: string;
  testId: string;
}) {
  const t = useTranslate();
  const [copied, setCopied] = useState<"idle" | "copied" | "failed">("idle");
  if (onTv()) return null;
  return (
    <SecondaryButton
      icon={copied === "copied" ? "copied" : "copy"}
      testId={testId}
      onClick={() => {
        void copyText(value).then((taken) =>
          setCopied(taken ? "copied" : "failed"),
        );
      }}
    >
      {copied === "copied"
        ? t("next.security.copied")
        : copied === "failed"
          ? t("next.security.copyFailed")
          : label}
    </SecondaryButton>
  );
}
