// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useLayoutEffect,
  useRef,
  type CSSProperties,
  type ReactNode,
  type Ref,
  type RefObject,
} from "react";
import { createPortal } from "react-dom";
import { useBackDismiss } from "@/lib/android-back";
import { androidApp } from "@/lib/android-bridge";
import { useRemoteFocusScope } from "@/lib/android-focus";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { NumberField, TextField } from "./controls";
import { useUnsavedQuestion } from "./unsaved-question";

/**
 * The parts of a full screen in the TV app: a title, cards of rows, large
 * fields, and a bar of buttons with Back at its end, all worked with a
 * remote. No other browser draws any of it.
 *
 * The screens are drawn for a width of 1280. `--spacing`, the step every
 * spacing utility counts in, is a share of the width here, so `h-15` is 60 of
 * those 1280 on every TV; type and corners count in the same step.
 */
export const TV_SCALE = { "--spacing": "calc(100vw / 320)" } as CSSProperties;

/** For ordinary controls inside a TV screen, which are drawn at their own size. */
export const PAGE_SCALE = { "--spacing": "0.25rem" } as CSSProperties;

const TEXT = "text-[length:calc(var(--spacing)*5)]";
const TEXT_MARK = "text-[length:calc(var(--spacing)*4.5)]";
const TEXT_LABEL = "text-[length:calc(var(--spacing)*4)]";
const ROUND_CARD = "rounded-[calc(var(--spacing)*4.5)]";
const ROUND_FIELD = "rounded-[calc(var(--spacing)*3.5)]";
const ROUND_BUTTON = "rounded-[calc(var(--spacing)*4)]";

/** Whether this is the TV app, where screens of their own take the place of some panels. */
export const onTv = (): boolean => androidApp() === "tv";

/**
 * One whole screen over the page, with the remote's focus kept inside it. It
 * starts on `initialFocus`, else on its first control.
 */
export function TvScreen({
  title,
  crumb,
  testId,
  bar,
  onBack,
  initialFocus,
  onKeyDown,
  form = false,
  children,
}: {
  title: string;
  crumb: string;
  testId?: string;
  /** The buttons before Back. */
  bar?: ReactNode;
  onBack: () => void;
  initialFocus?: RefObject<HTMLElement | null>;
  onKeyDown?: () => void;
  /**
   * The screen is a form over another: the remote's Back leaves it as its own
   * does, and either asks before it drops what was edited.
   */
  form?: boolean;
  children: ReactNode;
}) {
  const t = useTranslate();
  const screen = useRef<HTMLDivElement>(null);
  const { leave, question } = useUnsavedQuestion({
    form: form ? "watched" : undefined,
    open: true,
    root: screen,
    name: title,
    onLeave: onBack,
  });
  useBackDismiss(form, leave);
  useRemoteFocusScope(true, screen);
  useLayoutEffect(() => {
    initialFocus?.current?.focus();
  }, [initialFocus]);
  return createPortal(
    <div
      ref={screen}
      role="dialog"
      aria-modal="true"
      aria-label={title}
      data-testid={testId}
      onKeyDownCapture={onKeyDown}
      style={TV_SCALE}
      className={cn(
        "fixed inset-0 z-40 flex flex-col gap-6 bg-wv-app px-[var(--wv-safe-x)] py-[var(--wv-safe-y)] font-wv-ui leading-[1.3] text-wv-fg",
        TEXT,
      )}
    >
      <div className="flex flex-none items-baseline justify-between gap-6">
        <h1 className="min-w-0 truncate font-wv-title text-[length:calc(var(--spacing)*10)] font-semibold text-wv-strong">
          {title}
        </h1>
        <div className={cn("flex-none text-wv-muted", TEXT_MARK)}>{crumb}</div>
      </div>
      {children}
      <div className="mt-auto flex flex-none items-center gap-4">
        {bar}
        <TvButton className="ml-auto" onClick={leave}>
          {t("next.firstRun.back")}
        </TvButton>
      </div>
      {question}
    </div>,
    document.body,
  );
}

/**
 * What scrolls between a TV screen's title and its bar. It is a scrolling area
 * to the remote's arrows without being a stop of its own: everything in it is
 * reached by its rows and fields.
 */
export function TvScroll({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}) {
  return (
    <div
      data-remote-scroll=""
      style={{ overflowY: "auto" }}
      className={cn("flex min-h-0 flex-1 flex-col gap-6", className)}
    >
      {children}
    </div>
  );
}

/** A label over what it names, with a mark at its end such as "Searching". */
export function TvSection({
  label,
  mark,
  children,
}: {
  label: string;
  mark?: string | null;
  children?: ReactNode;
}) {
  return (
    <section
      aria-label={label}
      className={cn("flex flex-none flex-col gap-2", TEXT)}
    >
      <div
        className={cn(
          "flex items-center justify-between text-wv-muted",
          TEXT_LABEL,
        )}
      >
        <span>{label}</span>
        {mark ? (
          <span
            role="status"
            className={cn(
              "inline-flex items-center gap-2.5 text-wv-accent",
              TEXT_MARK,
            )}
          >
            <span
              aria-hidden="true"
              className="size-3 rounded-[calc(var(--spacing)*0.75)] bg-wv-accent"
            />
            {mark}
          </span>
        ) : null}
      </div>
      {children}
    </section>
  );
}

export function TvCard({
  ref,
  role,
  label,
  children,
}: {
  ref?: Ref<HTMLDivElement>;
  role?: "radiogroup";
  label?: string;
  children: ReactNode;
}) {
  return (
    <div
      ref={ref}
      role={role}
      aria-label={label}
      className={cn("flex flex-none flex-col bg-wv-card", ROUND_CARD)}
    >
      {children}
    </div>
  );
}

/** One row of a card: its name, then what else is known, each `[text, share of the width]`. */
export function TvRow({
  ref,
  cells,
  testId,
  chosen,
  switched,
  trailing,
  onFocus,
  onClick,
}: {
  ref?: Ref<HTMLButtonElement>;
  cells: readonly (readonly [text: string, grow: number])[];
  testId?: string;
  /** For a row that is one choice of several: whether it is the one made. */
  chosen?: boolean;
  /** For a row that is a switch: whether it is on. */
  switched?: boolean;
  /** What is drawn at the row's end, after its text. */
  trailing?: ReactNode;
  onFocus?: () => void;
  onClick: () => void;
}) {
  return (
    <button
      ref={ref}
      type="button"
      role={
        chosen !== undefined
          ? "radio"
          : switched !== undefined
            ? "switch"
            : undefined
      }
      aria-checked={chosen ?? switched}
      data-testid={testId}
      onClick={onClick}
      onFocus={onFocus}
      className={cn(
        "flex h-17 flex-none cursor-pointer items-center gap-6 border-b border-wv-card-line px-7 text-left last:border-b-0",
        "wv-ring-inside focus-visible:rounded-[calc(var(--spacing)*4.5)]",
        chosen && cn("bg-wv-ok-bg", ROUND_CARD),
      )}
    >
      {cells.map(([text, grow], index) => (
        <span
          key={index}
          style={{ flex: `${grow} 1 0` }}
          className={cn("min-w-0 truncate", index > 0 && "text-wv-muted")}
        >
          {text}
        </span>
      ))}
      {trailing}
    </button>
  );
}

export function TvField({
  ref,
  label,
  value,
  onChange,
  type,
  placeholder,
  secret,
  testId,
  className,
}: {
  ref?: Ref<HTMLInputElement>;
  label: string;
  value: string;
  onChange: (next: string) => void;
  type?: "text" | "password";
  placeholder?: string;
  secret?: boolean;
  testId?: string;
  className?: string;
}) {
  return (
    <div className={cn("flex min-w-0 flex-none flex-col gap-2", className)}>
      <span aria-hidden="true" className={cn("text-wv-muted", TEXT_LABEL)}>
        {label}
      </span>
      <TextField
        ref={ref}
        label={label}
        value={value}
        onChange={onChange}
        type={type}
        placeholder={placeholder}
        secret={secret}
        testId={testId}
        className={cn(
          "h-15 w-full border-wv-card-line px-5",
          TEXT,
          ROUND_FIELD,
        )}
      />
    </div>
  );
}

/** A whole number, drawn as the other fields are. */
export function TvNumberField({
  label,
  value,
  min,
  max,
  onChange,
  testId,
  className,
}: {
  label: string;
  value: number;
  min: number;
  max: number;
  onChange: (next: number) => void;
  testId?: string;
  className?: string;
}) {
  return (
    <div className={cn("flex min-w-0 flex-none flex-col gap-2", className)}>
      <span aria-hidden="true" className={cn("text-wv-muted", TEXT_LABEL)}>
        {label}
      </span>
      <NumberField
        label={label}
        value={value}
        min={min}
        max={max}
        onChange={onChange}
        testId={testId}
        className={cn(
          "h-15 w-full border-wv-card-line [&>input]:rounded-[inherit] [&>input]:px-5 [&>input]:text-[length:calc(var(--spacing)*5)]",
          ROUND_FIELD,
        )}
      />
    </div>
  );
}

export function TvButton({
  ref,
  onClick,
  primary = false,
  disabled,
  testId,
  className,
  children,
}: {
  ref?: Ref<HTMLButtonElement>;
  onClick: () => void;
  primary?: boolean;
  disabled?: boolean;
  testId?: string;
  className?: string;
  children: ReactNode;
}) {
  return (
    <button
      ref={ref}
      type="button"
      data-testid={testId}
      disabled={disabled}
      onClick={onClick}
      className={cn(
        "h-15 flex-none cursor-pointer px-7 font-semibold whitespace-nowrap",
        ROUND_BUTTON,
        primary
          ? "bg-wv-accent text-wv-on-accent"
          : "bg-wv-button-hover text-wv-fg",
        disabled && "cursor-default text-wv-disabled",
        className,
      )}
    >
      {children}
    </button>
  );
}

/** What went wrong, where its result would be. */
export function TvAlert({ children }: { children: ReactNode }) {
  return (
    <div
      role="alert"
      className={cn(
        "flex min-h-15 flex-none items-center border border-wv-danger-border bg-wv-danger-bg px-6 py-3 text-wv-error",
        ROUND_FIELD,
      )}
    >
      {children}
    </div>
  );
}

/** A result that is neither a list nor a failure. */
export function TvNote({
  testId,
  outcome,
  children,
}: {
  testId?: string;
  outcome?: string;
  children: ReactNode;
}) {
  return (
    <div
      role="status"
      data-testid={testId}
      data-outcome={outcome}
      className={cn(
        "flex min-h-15 flex-none items-center justify-between gap-6 bg-wv-card px-7 py-3 text-wv-muted",
        ROUND_CARD,
      )}
    >
      {children}
    </div>
  );
}
