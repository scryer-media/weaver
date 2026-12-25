// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useLayoutEffect,
  useRef,
  type ReactNode,
  type Ref,
  type RefObject,
} from "react";
import { useBackDismiss } from "@/lib/android-back";
import { remoteHeading, useRemoteFocusScope } from "@/lib/android-focus";
import { cn } from "@/lib/utils";
import { TextField } from "./controls";
import { Icon } from "./icons";
import { STRIP, TvBack, TvFrame } from "./tv-frame";
import { useUnsavedQuestion } from "./unsaved-question";

/**
 * The parts of a full screen in the TV app: cards of rows, large fields and
 * buttons, all worked with a remote. No other browser draws any of it. Sizes
 * count in `--spacing`, as in tv-frame.tsx.
 */
const TEXT = "text-[length:calc(var(--spacing)*5)]";
const TEXT_MARK = "text-[length:calc(var(--spacing)*4.5)]";
const TEXT_LABEL = "text-[length:calc(var(--spacing)*4)]";
const ROUND_CARD = "rounded-[calc(var(--spacing)*4.5)]";
const ROUND_FIELD = "rounded-[calc(var(--spacing)*3.5)]";
const ROUND_BUTTON = "rounded-[calc(var(--spacing)*4)]";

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
  return (
    <>
      <TvFrame
        ref={screen}
        title={title}
        crumb={crumb}
        testId={testId}
        onKeyDown={onKeyDown}
        bar={
          <>
            {bar}
            <TvBack onClick={leave} />
          </>
        }
      >
        <div className={cn("flex min-h-0 flex-1 flex-col gap-6", STRIP)}>
          {children}
        </div>
      </TvFrame>
      {question}
    </>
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
        {...remoteHeading}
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
  invalid,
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
  /** Marks what is typed as refused. */
  invalid?: boolean;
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
        invalid={invalid}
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

export function TvButton({
  ref,
  onClick,
  primary = false,
  removes = false,
  disabled,
  testId,
  className,
  children,
}: {
  ref?: Ref<HTMLButtonElement>;
  onClick: () => void;
  primary?: boolean;
  /** Removes what the page is about. */
  removes?: boolean;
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
        "flex h-15 flex-none cursor-pointer items-center justify-center gap-2.5 px-7 font-semibold whitespace-nowrap",
        ROUND_BUTTON,
        primary
          ? "bg-wv-accent text-wv-on-accent"
          : removes
            ? "border border-wv-danger-border bg-wv-button text-wv-error-text"
            : "bg-wv-button-hover text-wv-fg",
        disabled && "cursor-default text-wv-disabled",
        className,
      )}
    >
      {removes ? <Icon name="remove" size={22} className="flex-none" /> : null}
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
