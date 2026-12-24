// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { TextField } from "./controls";
import { Icon } from "./icons";

type Copied = "idle" | "copied" | "failed";

/** A secret being entered, typed or made: hidden until shown, and copied. */
export function RevealField({
  value,
  onChange,
  shown,
  onShown,
  label,
  words,
  placeholder,
  className,
  testIds,
}: {
  value: string;
  onChange: (next: string) => void;
  shown: boolean;
  onShown: (shown: boolean) => void;
  label: string;
  /** What its two buttons are called. */
  words: { show: string; hide: string; copy: string };
  placeholder?: string;
  className?: string;
  testIds: { field: string; show: string; copy: string };
}) {
  const t = useTranslate();
  // What was copied, so a changed secret reads as not copied yet.
  const [copied, setCopied] = useState<{ of: string; as: Copied }>({
    of: "",
    as: "idle",
  });
  const field = useRef<HTMLInputElement | null>(null);
  const state: Copied = copied.of === value ? copied.as : "idle";
  const empty = value === "";

  // A copy the browser refuses shows the secret selected, so the user's
  // own copy keystroke is the next thing to do.
  const copy = async () => {
    const taken = await copyText(value);
    setCopied({ of: value, as: taken ? "copied" : "failed" });
    if (taken) return;
    onShown(true);
    window.requestAnimationFrame(() => {
      field.current?.focus();
      field.current?.select();
    });
  };
  const showLabel = shown ? words.hide : words.show;
  const copyLabel =
    state === "copied"
      ? t("next.security.copied")
      : state === "failed"
        ? t("next.security.copyFailed")
        : words.copy;
  const inside =
    "flex w-9 items-center justify-center text-wv-dim enabled:cursor-pointer enabled:hover:text-wv-fg disabled:opacity-50";
  return (
    <span className={cn("relative block w-[268px] max-w-full", className)}>
      <TextField
        ref={field}
        value={value}
        onChange={onChange}
        label={label}
        placeholder={placeholder}
        type={shown ? "text" : "password"}
        secret
        className="w-full pr-[76px]"
        testId={testIds.field}
      />
      <span className="absolute inset-y-0 right-0 flex pr-1">
        <button
          type="button"
          title={showLabel}
          aria-label={showLabel}
          disabled={empty}
          onClick={() => onShown(!shown)}
          className={inside}
          data-testid={testIds.show}
        >
          <Icon name={shown ? "hide" : "show"} size={15} />
        </button>
        <button
          type="button"
          title={copyLabel}
          aria-label={copyLabel}
          disabled={empty}
          onClick={() => void copy()}
          className={inside}
          data-testid={testIds.copy}
          data-state={state}
        >
          <Icon name={state === "copied" ? "copied" : "copy"} size={15} />
        </button>
      </span>
    </span>
  );
}
