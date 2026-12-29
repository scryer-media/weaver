// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useId, useState, type ReactNode, type Ref } from "react";
import { createPortal } from "react-dom";
import { androidApp } from "@/lib/android-bridge";
import { cn } from "@/lib/utils";
import { testIds } from "@/next/testids";
import {
  matchingSuggestions,
  suggestionStep,
  type Suggestion,
} from "../data/suggestions";
import { placeMenu, TextField, usePinnedMenu } from "./controls";
import { Menu, MenuOption } from "./Menu";

/** One entry of the list under an `OptionField`. */
export interface FieldOption {
  key: string;
  content: ReactNode;
  onPick: () => void;
  testId?: string;
}

/**
 * A text field with a list under it, in the menu a Select opens: the arrows
 * mark an entry, Enter or a click picks it, and Escape and Tab shut the list.
 * Focus stays in the field, and the marked entry is named to it.
 */
export function OptionField({
  value,
  options,
  status,
  onChange,
  onEnter,
  onEscape,
  label,
  placeholder,
  invalid = false,
  mono,
  className,
  menuClassName,
  tallest,
  detached = false,
  ref,
  testId,
}: {
  value: string;
  options: readonly FieldOption[];
  /** What the list says while it has no entries; without it, an empty list stays shut. */
  status?: ReactNode;
  onChange: (next: string) => void;
  /** Enter with no entry marked. */
  onEnter?: () => void;
  /** Escape with the list shut. */
  onEscape?: () => void;
  label: string;
  placeholder?: string;
  /** Marks what is typed as refused. */
  invalid?: boolean;
  mono?: boolean;
  /** The field's width. */
  className?: string;
  menuClassName?: string;
  /** How tall the list may get, in pixels. */
  tallest?: number;
  /** Draws the list over the whole page, for a field in a bar that would clip it. */
  detached?: boolean;
  ref?: Ref<HTMLInputElement>;
  testId?: string;
}) {
  const id = useId();
  const {
    placement,
    setPlacement,
    triggerRef,
    open: wanted,
  } = usePinnedMenu<HTMLDivElement>(tallest);
  // By key, so the mark stays on its entry when others arrive around it.
  const [activeKey, setActiveKey] = useState<string | null>(null);
  const open = wanted && (options.length > 0 || status !== undefined);
  const at = options.findIndex((option) => option.key === activeKey);
  const active = at === -1 ? null : at;
  const optionId = (index: number) => `${id}-${index}`;
  const activeId = open && active !== null ? optionId(active) : undefined;

  useEffect(() => {
    if (activeId !== undefined)
      document.getElementById(activeId)?.scrollIntoView({ block: "nearest" });
  }, [activeId]);

  const show = () => {
    if (triggerRef.current !== null)
      setPlacement(placeMenu(triggerRef.current, tallest));
  };
  const close = () => {
    setPlacement(null);
    setActiveKey(null);
  };
  // A remote only passing over the field holds it read-only until OK is pressed.
  const enter = (field: HTMLInputElement) => {
    if (!field.readOnly && !wanted) show();
  };
  const pick = (option: FieldOption) => {
    option.onPick();
    close();
  };

  const menu = (
    <Menu
      open={open}
      listId={`${id}-list`}
      onDismiss={close}
      label={label}
      testId={testId === undefined ? undefined : testIds.menu(testId)}
      className={cn("fixed overflow-y-auto", menuClassName)}
      style={placement ?? undefined}
    >
      {options.length === 0 && status !== undefined ? (
        <div role="option" aria-disabled="true" aria-selected="false">
          {status}
        </div>
      ) : null}
      {options.map((option, index) => (
        <MenuOption
          key={option.key}
          id={optionId(index)}
          active={index === active}
          onSelect={() => pick(option)}
          testId={option.testId}
        >
          {option.content}
        </MenuOption>
      ))}
    </Menu>
  );

  return (
    <div
      ref={triggerRef}
      className={cn("relative min-w-0 max-w-full", className)}
    >
      <TextField
        ref={ref}
        label={label}
        placeholder={placeholder}
        value={value}
        invalid={invalid}
        mono={mono}
        autoComplete="off"
        className="w-full"
        combobox={{ open, listId: `${id}-list`, activeId }}
        // A refusal is read first: what is said of the field stands where the
        // menu would open.
        onFocus={(event) => {
          if (!invalid) enter(event.currentTarget);
        }}
        onClick={(event) => enter(event.currentTarget)}
        onBlur={close}
        onChange={(next) => {
          setActiveKey(null);
          if (!wanted) show();
          onChange(next);
        }}
        onKeyDown={(event) => {
          if (event.currentTarget.readOnly || event.nativeEvent.isComposing)
            return;
          // An open menu hears Escape before the field does.
          if (event.key === "Escape") return onEscape?.();
          // On a TV the arrows leave a field whose menu is shut.
          if (!open && androidApp() === "tv") return;
          const step = suggestionStep(event.key, open, active, options.length);
          if (step === null) {
            if (event.key === "Enter" && onEnter !== undefined) {
              event.preventDefault();
              onEnter();
              close();
            }
            return;
          }
          event.preventDefault();
          if (step.kind === "pick") return pick(options[step.index]!);
          if (!open) show();
          setActiveKey(options[step.index]!.key);
        }}
        testId={testId}
      />
      {detached ? createPortal(menu, document.body) : menu}
    </div>
  );
}

/**
 * A text field with suggestions under it. Typing narrows them and picking one
 * fills the field; anything else can be typed.
 */
export function Combobox({
  value,
  suggestions,
  onChange,
  label,
  placeholder,
  invalid,
  className,
  ref,
  testId,
}: {
  value: string;
  suggestions: readonly Suggestion[];
  onChange: (next: string) => void;
  label: string;
  placeholder?: string;
  /** Marks what is typed as refused. */
  invalid?: boolean;
  /** The field's width. */
  className?: string;
  ref?: Ref<HTMLInputElement>;
  testId?: string;
}) {
  const options = matchingSuggestions(suggestions, value).map(
    (suggestion): FieldOption => ({
      key: `${suggestion.value}:${suggestion.note ?? ""}`,
      onPick: () => onChange(suggestion.value),
      testId:
        testId === undefined
          ? undefined
          : testIds.option(testId, suggestion.value),
      content: (
        <>
          <span className="min-w-0 break-all">{suggestion.value}</span>
          {suggestion.note === undefined ? null : (
            <span className="ml-auto min-w-0 truncate text-wv-muted">
              {suggestion.note}
            </span>
          )}
        </>
      ),
    }),
  );
  return (
    <OptionField
      value={value}
      options={options}
      onChange={onChange}
      label={label}
      placeholder={placeholder}
      invalid={invalid}
      className={className}
      ref={ref}
      testId={testId}
    />
  );
}
