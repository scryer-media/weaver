// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { SecondaryButton } from "../components/controls";
import { PathField } from "./DirectoryBrowserDialog";

/** The scripts directory and the button that applies it, which asks first. */
export function ScriptDirectoryField({
  value,
  saved,
  busy,
  onChange,
  onApply,
  testId,
}: {
  value: string;
  saved: string;
  busy: boolean;
  onChange: (next: string) => void;
  onApply: () => void;
  testId: string;
}) {
  const t = useTranslate();
  return (
    <div
      data-testid={testId}
      className="flex min-w-0 flex-wrap items-center gap-3"
    >
      <PathField
        label={t("next.postProcessing.directory")}
        value={value}
        className="w-[360px] max-w-full"
        onChange={onChange}
      />
      <SecondaryButton
        icon="changeFolder"
        disabled={busy || value.trim() === saved}
        onClick={onApply}
      >
        {t("next.postProcessing.change")}
      </SecondaryButton>
    </div>
  );
}

/** Asked before another directory is applied, which turns every script job off. */
export function ScriptDirectoryConfirm({
  open,
  directory,
  busy,
  onConfirm,
  onDismiss,
}: {
  open: boolean;
  directory: string;
  busy: boolean;
  onConfirm: () => void;
  onDismiss: () => void;
}) {
  const t = useTranslate();
  return (
    <ConfirmDialog
      open={open}
      title={t("next.postProcessing.changeDirTitle")}
      note={directory}
      busy={busy}
      confirmLabel={t("next.postProcessing.changeDirConfirm")}
      body={t("next.postProcessing.changeDirBody")}
      onConfirm={onConfirm}
      onDismiss={onDismiss}
    />
  );
}
