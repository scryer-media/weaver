// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useId, useState, type Ref } from "react";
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

/**
 * A text field with suggestions under it, in the menu a Select opens. Typing
 * narrows them and picking one fills the field; anything else can be typed.
 * Focus stays in the field, and the marked suggestion is named to it.
 */
export function Combobox({
  value,
  suggestions,
  onChange,
  label,
  placeholder,
  invalid = false,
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
  const id = useId();
  const {
    placement,
    setPlacement,
    triggerRef,
    open: wanted,
  } = usePinnedMenu<HTMLDivElement>();
  const [active, setActive] = useState<number | null>(null);
  const matches = matchingSuggestions(suggestions, value);
  const open = wanted && matches.length > 0;
  const optionId = (index: number) => `${id}-${index}`;
  const marked = open && active !== null && active < matches.length;
  const activeId = marked ? optionId(active) : undefined;

  useEffect(() => {
    if (activeId !== undefined)
      document.getElementById(activeId)?.scrollIntoView({ block: "nearest" });
  }, [activeId]);

  const show = () => {
    if (triggerRef.current !== null)
      setPlacement(placeMenu(triggerRef.current));
  };
  const close = () => {
    setPlacement(null);
    setActive(null);
  };
  // A remote only passing over the field holds it read-only until OK is pressed.
  const enter = (field: HTMLInputElement) => {
    if (!field.readOnly && !wanted) show();
  };
  const pick = (index: number) => {
    onChange(matches[index]!.value);
    close();
  };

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
          setActive(null);
          if (!wanted) show();
          onChange(next);
        }}
        onKeyDown={(event) => {
          if (event.currentTarget.readOnly || event.nativeEvent.isComposing)
            return;
          // On a TV the arrows leave a field whose menu is shut.
          if (!open && androidApp() === "tv") return;
          const step = suggestionStep(event.key, open, active, matches.length);
          if (step === null) return;
          event.preventDefault();
          if (step.kind === "pick") return pick(step.index);
          if (!open) show();
          setActive(step.index);
        }}
        testId={testId}
      />
      <Menu
        open={open}
        listId={`${id}-list`}
        onDismiss={close}
        label={label}
        testId={testId === undefined ? undefined : testIds.menu(testId)}
        className="fixed overflow-y-auto"
        style={placement ?? undefined}
      >
        {matches.map((suggestion, index) => (
          <MenuOption
            key={`${suggestion.value}:${suggestion.note ?? ""}`}
            id={optionId(index)}
            active={index === active}
            onSelect={() => pick(index)}
            testId={
              testId === undefined
                ? undefined
                : testIds.option(testId, suggestion.value)
            }
          >
            <span className="min-w-0 break-all">{suggestion.value}</span>
            {suggestion.note === undefined ? null : (
              <span className="ml-auto min-w-0 truncate text-wv-muted">
                {suggestion.note}
              </span>
            )}
          </MenuOption>
        ))}
      </Menu>
    </div>
  );
}
