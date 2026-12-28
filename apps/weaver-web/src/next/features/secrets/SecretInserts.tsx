// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
  type RefObject,
} from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { testIds } from "@/next/testids";
import {
  SecondaryButton,
  TextArea,
  TextField,
} from "../../components/controls";
import { Icon } from "../../components/icons";
import {
  placeableSecrets,
  secretPlaceholder,
  type SecretRef,
} from "../../data/secrets";
import { Fold } from "../../pages/settings/framework";
import { insertAt } from "../webhooks/template-text";
import { FieldProblemText, type FieldProblem } from "./FieldProblem";

type TextInput = HTMLInputElement | HTMLTextAreaElement;

/** Puts text into a field in place of what is selected in it, and the caret behind it. */
export function useInsertAtCaret(
  value: string,
  onChange: (next: string) => void,
): {
  input: RefObject<TextInput | null>;
  /** Goes on an element around the field. */
  onFocus: () => void;
  insert: (text: string) => void;
} {
  const input = useRef<TextInput | null>(null);
  // A field never entered has no caret to insert at.
  const entered = useRef(false);
  const caret = useRef<number | null>(null);

  // The caret goes behind what was inserted once the field holds it.
  useLayoutEffect(() => {
    const at = caret.current;
    if (at === null) return;
    caret.current = null;
    input.current?.focus();
    input.current?.setSelectionRange(at, at);
  }, [value]);

  return {
    input,
    onFocus: () => {
      entered.current = true;
    },
    insert: (text) => {
      const node = input.current;
      const end = value.length;
      const from = entered.current ? (node?.selectionStart ?? end) : end;
      const to = entered.current ? (node?.selectionEnd ?? end) : end;
      const next = insertAt(value, text, from, to);
      caret.current = next.caret;
      onChange(next.text);
    },
  };
}

/** A group of the things a field can be given at its caret. */
export function InsertGroup({
  label,
  heading = false,
  children,
}: {
  label: string;
  /** Whether the group's name is drawn over it. */
  heading?: boolean;
  children: ReactNode;
}) {
  return (
    <div
      role="group"
      aria-label={label}
      className="flex flex-col gap-2 pt-[10px]"
    >
      {heading ? (
        <span
          aria-hidden="true"
          className="text-[12px] text-wv-muted wv-touch:text-[13px]"
        >
          {label}
        </span>
      ) : null}
      <div className="flex flex-wrap gap-2">{children}</div>
    </div>
  );
}

/** One thing a field can be given at its caret. */
export function InsertChip({
  onClick,
  testId,
  children,
}: {
  onClick: () => void;
  testId: string;
  children: ReactNode;
}) {
  return (
    <button
      type="button"
      data-testid={testId}
      onClick={onClick}
      className="flex min-h-8 max-w-full cursor-pointer items-center gap-2 border border-wv-control bg-wv-input px-[11px] font-wv-mono text-[11.5px] text-wv-fg hover:border-wv-control-hover wv-touch:min-h-11 wv-touch:rounded-wv-control wv-touch:text-[14px]"
    >
      {children}
    </button>
  );
}

/** The saved secrets a text can name, each put in as its placeholder. */
export function SecretInserts({
  secrets,
  heading,
  onInsert,
  testId,
}: {
  secrets: readonly SecretRef[];
  heading?: boolean;
  onInsert: (text: string) => void;
  /** Whose chips they are. */
  testId: string;
}) {
  const t = useTranslate();
  const placeable = placeableSecrets(secrets);
  if (placeable.length === 0) return null;
  return (
    <InsertGroup label={t("next.settings.panel.secrets")} heading={heading}>
      {placeable.map(({ id, name }) => (
        <InsertChip
          key={id}
          onClick={() => onInsert(secretPlaceholder(name))}
          testId={testIds.option(testId, id)}
        >
          <span className="min-w-0 truncate">{name}</span>
        </InsertChip>
      ))}
    </InsertGroup>
  );
}

/** A text field with a button beside it that opens the secrets it can name. */
export function SecretTextInput({
  label,
  value,
  onChange,
  onCommit,
  secrets,
  placeholder,
  type,
  rows,
  problem = null,
  testId,
}: {
  label: string;
  value: string;
  onChange: (next: string) => void;
  /** The field and its secrets are left, or Enter is pressed in it. */
  onCommit?: () => void;
  secrets: readonly SecretRef[];
  placeholder?: string;
  type?: "text" | "url";
  /** How many lines it is, for one that takes more than one. */
  rows?: number;
  /** What a refused save said of it. */
  problem?: FieldProblem | null;
  testId: string;
}) {
  const t = useTranslate();
  const { input, onFocus, insert } = useInsertAtCaret(value, onChange);
  const [open, setOpen] = useState(false);
  const none = placeableSecrets(secrets).length === 0;
  const button = testIds.option(testId, "secrets");
  const shared = {
    label,
    value,
    onChange,
    placeholder,
    invalid: problem !== null,
    testId,
  };
  return (
    <div
      className="flex w-full min-w-0 flex-col"
      onBlur={
        onCommit
          ? ({ currentTarget, relatedTarget }) => {
              if (!currentTarget.contains(relatedTarget)) onCommit();
            }
          : undefined
      }
    >
      <div className="flex min-w-0 items-start gap-2">
        <div className="flex min-w-0 flex-1" onFocus={onFocus}>
          {rows === undefined ? (
            <TextField
              {...shared}
              type={type}
              onKeyDown={
                onCommit
                  ? (event) => {
                      if (event.key === "Enter") onCommit();
                    }
                  : undefined
              }
              className="w-full min-w-0"
              ref={(node) => {
                input.current = node;
              }}
            />
          ) : (
            <TextArea
              {...shared}
              rows={rows}
              className="w-full"
              ref={(node) => {
                input.current = node;
              }}
            />
          )}
        </div>
        <SecondaryButton
          className="px-[10px]"
          title={t("next.settings.panel.secrets")}
          disabled={none}
          expanded={open && !none}
          onClick={() => setOpen(!open)}
          testId={button}
        >
          <Icon name="secrets" size={13} />
        </SecondaryButton>
      </div>
      <FieldProblemText problem={problem} />
      <Fold open={open && !none}>
        <SecretInserts secrets={secrets} onInsert={insert} testId={button} />
      </Fold>
    </div>
  );
}
