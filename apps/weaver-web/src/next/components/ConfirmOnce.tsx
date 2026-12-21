// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useMutation } from "urql";
import { DISMISS_CONFIRMATION_MUTATION } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import {
  confirmOnceDismissed,
  heldDismissedConfirmations,
  holdDismissedConfirmations,
  noteDismissedConfirmations,
  withDismissed,
  withoutDismissed,
  type ConfirmOnceId,
} from "@/next/data/confirm-once";
import { testIds } from "@/next/testids";
import { ConfirmDialog } from "./ConfirmDialog";
import { CheckBox } from "./controls";

/**
 * A confirmation with a "do not show this again" box.
 *
 * `ask(action)` runs the action at once when the server keeps this
 * confirmation dismissed, and otherwise opens the dialog and runs it on
 * confirm; before the dismissed ids have loaded, or when their load failed,
 * it asks. Confirming with the box ticked keeps it dismissed at once and
 * saves that on the server; a save that fails takes it back, so the dialog
 * shows again next time. Render `dialog` anywhere in the caller.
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
  const [, dismiss] = useMutation<
    { dismissConfirmation: string[] },
    { id: string }
  >(DISMISS_CONFIRMATION_MUTATION);

  const keepDismissed = () => {
    holdDismissedConfirmations(withDismissed(heldDismissedConfirmations(), id));
    void dismiss({ id }).then((result) => {
      if (result.data) {
        noteDismissedConfirmations(result.data.dismissConfirmation);
      } else {
        holdDismissedConfirmations(
          withoutDismissed(heldDismissedConfirmations(), id),
        );
      }
    });
  };

  const ask = (action: () => void) => {
    if (confirmOnceDismissed(heldDismissedConfirmations(), id)) {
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
          keepDismissed();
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
