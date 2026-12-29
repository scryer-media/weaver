// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { remoteFirst } from "@/lib/android-focus";
import { useTranslate } from "@/lib/context/translate-context";
import { Dialog, DismissButton } from "./Dialog";
import { DangerButton, PrimaryButton, SecondaryButton } from "./controls";
import { testIds } from "@/next/testids";

/**
 * One confirmation shape for every destructive action in the Next UI.
 *
 * An action that can go two ways — drop the record, or the record and what it
 * points at — passes the milder one as `alternative`: it sits between Cancel
 * and the confirm as an outlined button, and the confirm turns solid red.
 */
export function ConfirmDialog({
  open,
  title,
  fullTitle,
  note,
  body,
  confirmLabel,
  dismissLabel,
  destructive = true,
  busy = false,
  onConfirm,
  onDismiss,
  alternative,
  solid = false,
  testId,
}: {
  open: boolean;
  title: string;
  /** What `title` is short for. */
  fullTitle?: string;
  note?: ReactNode;
  body: ReactNode;
  confirmLabel?: string;
  /** For an action that is itself a cancel, where a plain "Cancel" beside it would read as the action. */
  dismissLabel?: string;
  destructive?: boolean;
  busy?: boolean;
  onConfirm: () => void;
  onDismiss: () => void;
  /** A second way out; red unless `plain`, for one that changes nothing it cannot undo. */
  alternative?: { label: string; onConfirm: () => void; plain?: boolean };
  /** Fill a lone destructive confirm red, as it is when it sits beside an alternative. */
  solid?: boolean;
  testId?: string;
}) {
  const t = useTranslate();
  return (
    <Dialog
      open={open}
      title={title}
      fullTitle={fullTitle}
      note={note}
      width={alternative === undefined ? 440 : 540}
      onDismiss={onDismiss}
      testId={testId}
      footer={
        <>
          {/* A remote's first OK lands on the way out, whatever the body holds,
              or on what is asked when it takes nothing away. */}
          <span className="contents" {...(destructive ? remoteFirst : {})}>
            <DismissButton onClick={onDismiss} testId={testIds.confirmDismiss}>
              {dismissLabel ?? t("action.cancel")}
            </DismissButton>
          </span>
          {alternative === undefined ? null : alternative.plain ? (
            <SecondaryButton
              onClick={alternative.onConfirm}
              disabled={busy}
              testId={testIds.confirmAlternative}
            >
              {alternative.label}
            </SecondaryButton>
          ) : (
            <DangerButton
              onClick={alternative.onConfirm}
              disabled={busy}
              testId={testIds.confirmAlternative}
            >
              {alternative.label}
            </DangerButton>
          )}
          {destructive ? (
            <DangerButton
              onClick={onConfirm}
              disabled={busy}
              solid={solid || alternative !== undefined}
              testId={testIds.confirmAccept}
            >
              {confirmLabel ?? t("next.common.remove")}
            </DangerButton>
          ) : (
            <span className="contents" {...remoteFirst}>
              <PrimaryButton
                onClick={onConfirm}
                disabled={busy}
                testId={testIds.confirmAccept}
              >
                {confirmLabel ?? t("next.common.remove")}
              </PrimaryButton>
            </span>
          )}
        </>
      }
    >
      <div className="px-4 sm:px-6 py-5 text-[13px] leading-[1.55] text-pretty text-wv-secondary">
        {body}
      </div>
    </Dialog>
  );
}
