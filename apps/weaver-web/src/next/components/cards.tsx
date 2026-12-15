// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { Dialog } from "./Dialog";
import { PrimaryButton } from "./controls";
import { Icon, type IconName } from "./icons";

/** A small heading over a group of cards, at phone width. */
export function GroupHeading({
  children,
  aside,
  testId,
}: {
  children: ReactNode;
  /** A short note at the heading's right end. */
  aside?: ReactNode;
  testId?: string;
}) {
  return (
    <div className="flex h-[42px] flex-none items-center gap-2 pt-1 pr-4 pl-7">
      <h2 className="m-0 font-wv-title text-[11px] leading-none font-semibold tracking-[0.1em] whitespace-nowrap text-wv-eyebrow uppercase">
        {children}
      </h2>
      {aside === undefined ? null : (
        <span
          data-testid={testId}
          className="ml-auto truncate font-wv-mono text-[11px] text-wv-note"
        >
          {aside}
        </span>
      )}
    </div>
  );
}

/** A rounded card on the page's ground, at phone width. */
export function Card({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}) {
  return (
    <div
      className={cn(
        "mx-3 flex-none overflow-hidden rounded-wv-card border border-wv-card-edge bg-wv-card",
        className,
      )}
    >
      {children}
    </div>
  );
}

/**
 * A row showing a setting's label and value, at phone width. Tapping it opens
 * a sheet holding the control, with the setting's help; a field that commits
 * when it is left does so before the sheet goes.
 */
export function SheetRow({
  label,
  value,
  help,
  below,
  inline = false,
  icon,
  testId,
  className,
  children,
}: {
  label: string;
  /** The value at the row's right end, before a chevron, instead of under the label. */
  inline?: boolean;
  /** Drawn before the label of an inline row. */
  icon?: IconName;
  value: ReactNode;
  help?: ReactNode;
  /** A short line under the value in the row and under the control in the sheet. */
  below?: ReactNode;
  testId?: string;
  className?: string;
  children: ReactNode;
}) {
  const t = useTranslate();
  const [open, setOpen] = useState(false);
  const [sheet, setSheet] = useState<HTMLDivElement | null>(null);
  const close = () => {
    const focused = document.activeElement;
    if (focused instanceof HTMLElement && sheet?.contains(focused)) {
      focused.blur();
    }
    setOpen(false);
  };
  return (
    <div className={className}>
      <button
        type="button"
        aria-haspopup="dialog"
        aria-expanded={open}
        data-testid={testId}
        onClick={() => setOpen(true)}
        className={cn(
          "flex min-h-[60px] w-full cursor-pointer px-4 py-[10px] text-left active:bg-wv-row-hover",
          inline ? "items-center gap-3" : "flex-col justify-center gap-[2px]",
        )}
      >
        {inline && icon !== undefined ? (
          <Icon name={icon} size={20} className="flex-none text-wv-muted" />
        ) : null}
        <span
          className={cn(
            "text-[15px] leading-5 text-wv-fg [overflow-wrap:anywhere]",
            inline && "min-w-0 flex-1",
          )}
        >
          {label}
        </span>
        <span
          className={cn(
            "text-[13px] leading-[18px] text-wv-muted [overflow-wrap:anywhere]",
            inline && "max-w-[50%] min-w-0 truncate text-right",
          )}
        >
          {value === "" ? "—" : value}
        </span>
        {inline ? (
          <Icon name="open" size={18} className="flex-none text-wv-muted" />
        ) : null}
        {below === undefined || inline ? null : (
          <span className="text-[12px] leading-4 text-wv-muted">{below}</span>
        )}
      </button>
      <Dialog
        open={open}
        title={label}
        onDismiss={close}
        footer={
          <PrimaryButton onClick={close}>
            {t("next.completed.done")}
          </PrimaryButton>
        }
      >
        <div ref={setSheet} className="flex flex-col gap-3 px-6 pt-1 pb-2">
          {help === undefined ? null : (
            <p className="m-0 text-[13px] leading-[1.45] text-pretty text-wv-muted">
              {help}
            </p>
          )}
          <div className="flex min-w-0 flex-col [&>*]:!w-full [&>*]:!max-w-full">
            {children}
          </div>
          {below === undefined ? null : (
            <div className="font-wv-mono text-[12px] text-wv-muted">
              {below}
            </div>
          )}
        </div>
      </Dialog>
    </div>
  );
}
