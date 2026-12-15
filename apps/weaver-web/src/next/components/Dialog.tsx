// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useLayoutEffect, useRef, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { useBackDismiss } from "@/lib/android-back";
import { useRemoteFocusScope } from "@/lib/android-focus";
import { cn } from "@/lib/utils";

/**
 * Dialogs open right now, oldest first. A dialog can open another — a folder
 * picker over the record editor it fills — and Escape closes only the top one.
 */
const openDialogs: object[] = [];

/** Whether any dialog is open, so a page's own Escape leaves it to the dialog. */
export function anyDialogOpen(): boolean {
  return openDialogs.length > 0;
}

/**
 * A modal panel.
 *
 * The handoff designs no dialogs — every surface it draws is in-place — so
 * this is the system applied rather than a fixture copied: the chrome surface,
 * a 56px header identical to the top bar's, hairline-separated content, square
 * corners, and the menu shadow, which is the only shadow the design allows.
 */
export function Dialog({
  open,
  title,
  note,
  onDismiss,
  footer,
  width = 520,
  overlay,
  children,
  testId,
}: {
  open: boolean;
  title: string;
  note?: ReactNode;
  onDismiss: () => void;
  footer?: ReactNode;
  width?: number;
  /** Laid over the whole panel, header and footer included: a `WorkingOverlay`. */
  overlay?: ReactNode;
  children: ReactNode;
  testId?: string;
}) {
  // Read through a ref so a re-render with a fresh callback keeps this
  // dialog's place in the stack instead of re-registering it on top.
  const dismissRef = useRef(onDismiss);
  useLayoutEffect(() => {
    dismissRef.current = onDismiss;
  });
  useEffect(() => {
    if (!open) {
      return;
    }
    const layer = {};
    openDialogs.push(layer);
    const onKeyDown = (event: KeyboardEvent) => {
      if (
        event.key === "Escape" &&
        openDialogs[openDialogs.length - 1] === layer
      ) {
        dismissRef.current();
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("keydown", onKeyDown);
      openDialogs.splice(openDialogs.indexOf(layer), 1);
    };
  }, [open]);
  // In the Android app Back closes the dialog as Escape does, and a remote's
  // focus starts inside it and goes back to its opener.
  useBackDismiss(open, () => dismissRef.current());
  const panel = useRef<HTMLDivElement>(null);
  useRemoteFocusScope(open, panel);

  if (!open) {
    return null;
  }

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-[rgb(0_0_0_/_0.55)] p-6"
      onPointerDown={(event) => {
        if (event.target === event.currentTarget) {
          onDismiss();
        }
      }}
    >
      <div
        ref={panel}
        role="dialog"
        data-testid={testId}
        aria-modal="true"
        aria-label={title}
        style={{ width }}
        className={cn(
          "relative flex max-h-full max-w-full flex-col border border-wv-control bg-wv-chrome text-wv-fg shadow-wv-menu",
        )}
      >
        {/* Centred in the bar as a group; the title and note share a baseline inside it. */}
        <header className="flex h-14 flex-none items-center border-b border-wv-line-strong px-4 sm:px-6">
          <div className="flex min-w-0 items-baseline gap-[10px]">
            <h2 className="flex-none font-wv-title text-[15px] font-semibold tracking-[-0.01em]">
              {title}
            </h2>
            {note === undefined ? null : (
              <span className="truncate font-wv-mono text-[11.5px] text-wv-muted">
                {note}
              </span>
            )}
          </div>
        </header>
        <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
          {children}
        </div>
        {/* On a phone the last button, the dialog's own action, takes a full line under the rest. */}
        {footer === undefined ? null : (
          <div className="flex flex-none flex-wrap items-center justify-end gap-[10px] border-t border-wv-line-strong px-4 sm:px-6 py-4 max-sm:[&>:last-child]:basis-full max-sm:[&>:last-child]:justify-center">
            {footer}
          </div>
        )}
        {overlay}
      </div>
    </div>,
    document.body,
  );
}
