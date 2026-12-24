// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton, TextArea, TextField } from "./controls";

/** A secret the daemon holds: blank keeps it, a value replaces it, Clear removes it. */
export function StoredSecret({
  label,
  edit,
  onText,
  onCleared,
  password = false,
  multiline = false,
  testId,
}: {
  label: string;
  /** A string replaces the stored secret, `null` clears it, absent keeps it. */
  edit: string | null | undefined;
  /** What is typed; empty keeps the stored secret again. */
  onText: (next: string) => void;
  onCleared: (cleared: boolean) => void;
  password?: boolean;
  multiline?: boolean;
  testId?: string;
}) {
  const t = useTranslate();
  const cleared = edit === null;
  const value = edit ?? "";
  const placeholder = cleared
    ? t("next.proxies.clearedPlaceholder")
    : "••••••••";
  return (
    <div className="flex items-start justify-end gap-2">
      {multiline ? (
        <TextArea
          label={label}
          value={value}
          rows={3}
          placeholder={placeholder}
          secret
          className="w-[190px]"
          onChange={onText}
          testId={testId}
        />
      ) : (
        <TextField
          label={label}
          value={value}
          type={password ? "password" : "text"}
          secret
          placeholder={placeholder}
          className="w-[190px] max-w-full"
          onChange={onText}
          testId={testId}
        />
      )}
      <SecondaryButton onClick={() => onCleared(!cleared)}>
        {cleared ? t("next.proxies.keepStored") : t("next.proxies.clearStored")}
      </SecondaryButton>
    </div>
  );
}
