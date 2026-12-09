// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import {
  confirmOnceDismissed,
  dismissConfirmOnce,
  type ConfirmOnceId,
} from "@/next/data/confirm-once";
import { testIds } from "@/next/testids";
import { ConfirmDialog } from "./ConfirmDialog";
import { CheckBox } from "./controls";

/**
 * A confirmation with a "do not show this again" box.
 *
 * `ask(action)` runs the action at once when someone dismissed this
 * confirmation for good, and otherwise opens the dialog and runs it on
 * confirm. Render `dialog` anywhere in the caller.
 */
export function useConfirmOnce({
  id,
  title,
  body,
  confirmLabel,
}: {
  id: ConfirmOnceId;
  title: string;
  body: ReactNode;
  confirmLabel?: string;
}): { ask: (action: () => void) => void; dialog: ReactNode } {
  const t = useTranslate();
  const [pending, setPending] = useState<(() => void) | null>(null);
  const [remember, setRemember] = useState(false);
  const rememberLabel = t("next.confirmOnce.dontShowAgain");

  const ask = (action: () => void) => {
    if (confirmOnceDismissed(id)) {
      action();
      return;
    }
    setRemember(false);
    setPending(() => action);
  };

  const dialog = (
    <ConfirmDialog
      open={pending !== null}
      title={title}
      destructive={false}
      confirmLabel={confirmLabel ?? t("next.common.confirm")}
      onDismiss={() => setPending(null)}
      onConfirm={() => {
        if (remember) {
          dismissConfirmOnce(id);
        }
        const action = pending;
        setPending(null);
        action?.();
      }}
      testId={testIds.dialog(`confirm-once-${id}`)}
      body={
        <>
          <div>{body}</div>
          <div className="mt-4 flex items-center gap-2 text-wv-primary">
            <CheckBox
              checked={remember}
              onChange={setRemember}
              label={rememberLabel}
              testId={testIds.confirmOnceRemember}
            />
            <span
              aria-hidden="true"
              className="cursor-pointer select-none"
              onClick={() => setRemember(!remember)}
            >
              {rememberLabel}
            </span>
          </div>
        </>
      }
    />
  );

  return { ask, dialog };
}
