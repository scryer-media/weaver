// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type ComponentProps,
  type ReactNode,
  type RefObject,
} from "react";
import { createPortal } from "react-dom";
import { useBackDismiss } from "@/lib/android-back";
import { useRemoteFocusScope } from "@/lib/android-focus";
import { cn } from "@/lib/utils";
import { onTv, TvBack, TvFormRows, TvFrame } from "./tv-frame";
import { SecondaryButton } from "./controls";
import { useUnsavedQuestion, type FormEdits } from "./unsaved-question";
import { useTouchLayout } from "./use-touch-layout";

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
 *
 * At phone width it is a bottom sheet instead: rounded at the top, with a grab
 * handle, its actions at the foot above the safe area, and its foot kept above
 * the on-screen keyboard. Tab stays inside the sheet there, and focus returns
 * to what opened it once it closes.
 *
 * On a tablet it is a centred card, 560px at most and well rounded, laid out
 * as the sheet is and kept above the keyboard the same way.
 *
 * In the TV app it is a whole screen as every other there: the footer is its
 * bar, turned about so that its main action comes first and its
 * `DismissButton` last.
 */
export function Dialog({
  open,
  title,
  fullTitle,
  note,
  onDismiss,
  footer,
  width = 520,
  overlay,
  children,
  testId,
  form,
}: {
  open: boolean;
  title: string;
  /** What `title` is short for. */
  fullTitle?: string;
  note?: ReactNode;
  onDismiss: () => void;
  footer?: ReactNode;
  width?: number;
  /** Laid over the whole panel, header and footer included: a `WorkingOverlay`. */
  overlay?: ReactNode;
  children: ReactNode;
  testId?: string;
  /** Set where there is something to save, so that Back on a TV asks first. */
  form?: FormEdits;
}) {
  const panel = useRef<HTMLDivElement>(null);
  const { leave, question } = useUnsavedQuestion({
    form,
    open,
    root: panel,
    name: title,
    onLeave: onDismiss,
  });
  // Read through a ref so a re-render with a fresh callback keeps this
  // dialog's place in the stack instead of re-registering it on top.
  const leaveRef = useRef(leave);
  useLayoutEffect(() => {
    leaveRef.current = leave;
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
        leaveRef.current();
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
  useBackDismiss(open, () => leaveRef.current());
  useRemoteFocusScope(open, panel);
  const touch = useTouchLayout();
  useSheetFocus(open && touch, panel);
  const keyboard = useKeyboardInset(open && touch);

  if (!open) {
    return null;
  }

  if (onTv()) {
    return (
      <>
        <TvFrame
          ref={panel}
          title={title}
          crumb={note}
          testId={testId}
          over={overlay}
          bar={
            footer === undefined ? (
              <TvBack onClick={onDismiss} />
            ) : (
              <div className="flex min-w-0 flex-1 flex-row-reverse items-center justify-end gap-4 [&>*]:!basis-auto">
                {footer}
              </div>
            )
          }
        >
          <TvFormRows scrolls>{children}</TvFormRows>
        </TvFrame>
        {question}
      </>
    );
  }

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-[rgb(0_0_0_/_0.55)] p-6 max-sm:items-end max-sm:p-0 max-sm:pt-6"
      style={touch && keyboard > 0 ? { bottom: keyboard } : undefined}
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
        tabIndex={touch ? -1 : undefined}
        style={{ width }}
        className={cn(
          "relative flex max-h-full max-w-full flex-col border border-wv-control bg-wv-chrome text-wv-fg shadow-wv-menu",
          SHEET,
          CARD,
          footer === undefined &&
            "max-sm:pb-[max(12px,env(safe-area-inset-bottom))] wv-touch:sm:pb-4",
        )}
      >
        <SheetHandle />
        {/* Centred in the bar as a group; the title and note share a baseline inside it. */}
        <header className="flex h-14 flex-none items-center border-b border-wv-line-strong px-4 sm:px-6 max-sm:h-auto max-sm:min-h-9 max-sm:border-b-0 max-sm:px-7 max-sm:pt-2 max-sm:pb-4 wv-touch:sm:h-auto wv-touch:sm:border-b-0 wv-touch:sm:px-7 wv-touch:sm:pt-6 wv-touch:sm:pb-4">
          <div className="flex min-w-0 items-baseline gap-[10px] max-sm:flex-wrap">
            <h2
              title={fullTitle}
              className="flex-none font-wv-title text-[15px] font-semibold tracking-[-0.01em] max-sm:flex-initial max-sm:text-[21px] max-sm:leading-[28px] wv-touch:sm:flex-initial wv-touch:sm:text-[21px] wv-touch:sm:leading-[28px]"
            >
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
        {/* On a phone the buttons share the width two to a line, so a third or fourth starts a new one. */}
        {footer === undefined ? null : (
          <div className="flex flex-none flex-wrap items-center justify-end gap-[10px] border-t border-wv-line-strong px-4 sm:px-6 py-4 max-sm:border-t-0 max-sm:px-3 max-sm:pt-3 max-sm:pb-[max(1rem,env(safe-area-inset-bottom))] max-sm:[&>*]:min-w-0 max-sm:[&>*]:flex-[1_1_40%] max-sm:[&>*]:justify-center wv-touch:sm:border-t-0 wv-touch:sm:px-6 wv-touch:sm:pt-3 wv-touch:sm:pb-6 wv-touch:sm:[&>*]:min-h-[46px]">
            {footer}
          </div>
        )}
        {overlay}
      </div>
      {question}
    </div>,
    document.body,
  );
}

/** The footer's way out without the dialog's action: "Cancel" or "Close". */
export function DismissButton({
  className,
  ...button
}: ComponentProps<typeof SecondaryButton>) {
  return (
    <SecondaryButton
      {...button}
      // The first in the turned-about bar is the one at its right end.
      className={cn(onTv() && "order-first ml-auto", className)}
    />
  );
}

/**
 * A bottom sheet's panel at phone width: the whole width, rounded at the top,
 * on the page's own ground, and never taller than the screen below its top
 * margin.
 */
export const SHEET =
  "max-sm:!w-full max-sm:rounded-t-wv-sheet max-sm:border-x-0 max-sm:border-b-0 max-sm:border-wv-hairline max-sm:bg-wv-app max-sm:shadow-none";

/** A dialog's panel on a tablet: a centred card, 560px at most. */
export const CARD =
  "wv-touch:sm:!max-w-[min(560px,100%)] wv-touch:sm:rounded-[28px] wv-touch:sm:border-wv-hairline wv-touch:sm:bg-wv-app wv-touch:sm:shadow-wv-float";

/** The grab handle at the top of a bottom sheet; drawn only at phone width. */
export function SheetHandle() {
  return (
    <div
      aria-hidden="true"
      className="mx-auto mt-3 mb-2 hidden h-1 w-9 flex-none rounded-[2px] bg-wv-control max-sm:block"
    />
  );
}

/**
 * Keep Tab inside an open sheet, start focus inside it, and give focus back
 * to what opened it once it shuts.
 */
export function useSheetFocus(
  active: boolean,
  panel: RefObject<HTMLElement | null>,
): void {
  useEffect(() => {
    const node = panel.current;
    if (!active || node === null) {
      return;
    }
    const opener =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
    if (!node.contains(document.activeElement)) {
      node.focus({ preventScroll: true });
    }
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Tab") return;
      const items = Array.from(
        node.querySelectorAll<HTMLElement>(FOCUSABLE),
      ).filter((item) => item.offsetParent !== null || item === node);
      if (items.length === 0) {
        event.preventDefault();
        return;
      }
      const first = items[0]!;
      const last = items[items.length - 1]!;
      const current = document.activeElement;
      if (event.shiftKey && (current === first || current === node)) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && current === last) {
        event.preventDefault();
        first.focus();
      } else if (!node.contains(current)) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("keydown", onKeyDown);
      if (opener !== null && opener.isConnected) {
        opener.focus({ preventScroll: true });
      }
    };
  }, [active, panel]);
}

const FOCUSABLE =
  'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

/**
 * How far the on-screen keyboard covers the bottom of the page, in CSS
 * pixels, while `active`: a phone browser lays the keyboard over the page
 * rather than shrinking it, so a sheet at the bottom would sit under it.
 */
export function useKeyboardInset(active: boolean): number {
  const [inset, setInset] = useState(0);
  useEffect(() => {
    const viewport = window.visualViewport;
    if (!active || !viewport) {
      setInset(0);
      return;
    }
    const measure = () =>
      setInset(
        Math.max(
          0,
          Math.round(window.innerHeight - viewport.height - viewport.offsetTop),
        ),
      );
    measure();
    viewport.addEventListener("resize", measure);
    viewport.addEventListener("scroll", measure);
    return () => {
      viewport.removeEventListener("resize", measure);
      viewport.removeEventListener("scroll", measure);
    };
  }, [active]);
  return inset;
}
