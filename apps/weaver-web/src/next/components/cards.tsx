// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type KeyboardEvent, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { Dialog } from "./Dialog";
import { PrimaryButton } from "./controls";
import { Icon, type IconName } from "./icons";
import { onTv, TV_FORM_ACTIONS } from "./tv-frame";

/**
 * A path that keeps its last folder in view: when it does not fit, the cut is
 * made before the last segment, so paths that share a long start stay apart.
 */
export function MiddleCut({
  path,
  className,
}: {
  path: string;
  className?: string;
}) {
  const end = /[\\/]$/.test(path) ? path.length - 2 : path.length - 1;
  const at = Math.max(path.lastIndexOf("/", end), path.lastIndexOf("\\", end));
  const head = at > 0 ? path.slice(0, at + 1) : "";
  const tail = at > 0 ? path.slice(at + 1) : path;
  return (
    <span title={path} className={cn("flex min-w-0", className)}>
      <span className="sr-only">{path}</span>
      {head ? (
        <span aria-hidden="true" className="min-w-[2ch] truncate">
          {head}
        </span>
      ) : null}
      <span aria-hidden="true" className="max-w-[75%] flex-none truncate">
        {tail}
      </span>
    </span>
  );
}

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
        "mx-3 flex-none overflow-hidden rounded-wv-card border wv-touch:first:mt-3 border-wv-card-edge bg-wv-card",
        // A row's focus ring is drawn inside it: it turns the card's corners.
        "[&>*:first-child]:rounded-t-[inherit] [&>*:last-child]:rounded-b-[inherit]",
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

/**
 * One row of a table, as a card shows it: the row's name, then its figures
 * side by side, each under its column's label.
 */
export function StatRow({
  name,
  nameClassName,
  stats,
  columns = Math.min(stats.length, 4),
  children,
  testId,
}: {
  name: ReactNode;
  nameClassName?: string;
  stats: readonly (readonly [label: string, value: ReactNode])[];
  columns?: number;
  /** Drawn between the name and the figures: a bar. */
  children?: ReactNode;
  testId?: string;
}) {
  return (
    <div
      data-testid={testId}
      className="flex flex-col gap-2 border-b border-wv-hairline px-4 pt-[13px] pb-[14px]"
    >
      <span
        className={cn(
          "truncate font-wv-mono text-[15px] leading-5 font-medium text-wv-fg",
          nameClassName,
        )}
      >
        {name}
      </span>
      {children}
      <div
        className="grid gap-3"
        style={{
          gridTemplateColumns: `repeat(${columns}, minmax(0, 1fr))`,
        }}
      >
        {stats.map(([label, value]) => (
          <span key={label} className="flex min-w-0 flex-col justify-between">
            <span className="block font-wv-title text-[11px] leading-[14px] font-semibold tracking-[0.1em] [overflow-wrap:anywhere] text-wv-muted uppercase">
              {label}
            </span>
            <span className="mt-1 block truncate font-wv-mono text-[13px] text-wv-secondary">
              {value}
            </span>
          </span>
        ))}
      </div>
    </div>
  );
}

/** The status at the head of a record's lines: a square of its colour, then its word. */
export function RecordStatus({
  color,
  children,
}: {
  color: string;
  children: ReactNode;
}) {
  return (
    <span className="flex min-w-0 items-center gap-2">
      <span
        aria-hidden="true"
        className="size-[7px] flex-none"
        style={{ background: color }}
      />
      <span className="min-w-0 [overflow-wrap:anywhere]">{children}</span>
    </span>
  );
}

/** A labelled figure on a line of a record's card: the label faint, then the value. */
export function TouchFact({
  label,
  value,
}: {
  label: string;
  value: ReactNode;
}) {
  return (
    <span className="flex min-w-0 flex-wrap gap-x-2">
      <span className="text-wv-faint">{label}</span>
      <span className="min-w-0 [overflow-wrap:anywhere]">{value}</span>
    </span>
  );
}

/** What a record shows as a card: see {@link RecordCard}. */
export interface RecordCardModel {
  /** The record's name, for the actions sheet's title. */
  name: string;
  /** Drawn in place of the name, such as a host and its port. */
  title?: ReactNode;
  /** The title's look where it is the record's figure, such as a schedule's time. */
  titleClassName?: string;
  status?: ReactNode;
  lines?: readonly ReactNode[];
  /** A control at the card's end, such as an on/off toggle. */
  end?: ReactNode;
  /** The record's other actions, behind a "More actions" button at its end. */
  actions?: ReactNode;
  /** What tapping the record does, drawn at its end: editing it unless said otherwise. */
  mark?: IconName;
  /** The record is shown, never opened, though the list's others are. */
  fixed?: boolean;
}

/**
 * One record of a list, at touch width: its name, a status, a line or two
 * under it, and a control or an actions button at its end. The row itself
 * carries what tapping it does; `rowProps` hold its role, keys and test id.
 * A row that opens something and has nothing else at its end shows what it
 * does, a pen unless the model names another mark.
 */
export function RecordCard({
  model,
  opens,
  rowProps,
  className,
}: {
  model: RecordCardModel;
  opens: boolean;
  rowProps: Record<string, unknown>;
  className?: string;
}) {
  const t = useTranslate();
  const [sheet, setSheet] = useState(false);
  const opensIt = opens && !model.fixed;
  const stop = (event: { stopPropagation: () => void }) =>
    event.stopPropagation();
  // Only the keys that press the row: a remote's arrows go on from its controls.
  const stopPress = (event: KeyboardEvent) => {
    if (event.key === "Enter" || event.key === " ") event.stopPropagation();
  };
  return (
    <div
      {...rowProps}
      className={cn(
        "flex min-h-[60px] items-center gap-3 border-b border-wv-hairline py-3 pr-2 pl-4 text-left",
        opensIt && "cursor-pointer active:bg-wv-row-hover",
        className,
      )}
    >
      <div className="flex min-w-0 flex-1 flex-col gap-1">
        <span
          className={cn(
            "min-w-0 truncate font-wv-mono text-[15px] leading-5 font-medium text-wv-fg",
            model.titleClassName,
          )}
        >
          {model.title ?? model.name}
        </span>
        {model.status === undefined ? null : (
          <span className="font-wv-mono text-[13px] leading-[18px] text-wv-secondary">
            {model.status}
          </span>
        )}
        {(model.lines ?? []).map((line, index) => (
          <span
            key={index}
            className="font-wv-mono text-[13px] leading-[18px] text-wv-muted [overflow-wrap:anywhere]"
          >
            {line}
          </span>
        ))}
      </div>
      {model.end === undefined ? null : (
        <span
          className="flex flex-none items-center pr-2"
          onClick={stop}
          onKeyDown={stopPress}
        >
          {model.end}
        </span>
      )}
      {model.actions === undefined ? null : (
        <span className="flex-none" onClick={stop} onKeyDown={stopPress}>
          <button
            type="button"
            aria-label={t("next.common.moreActions")}
            aria-haspopup="dialog"
            aria-expanded={sheet}
            onClick={() => setSheet(true)}
            className="flex size-11 cursor-pointer items-center justify-center rounded-wv-control text-wv-secondary active:bg-wv-row-hover"
          >
            <Icon name="moreActions" size={20} />
          </button>
          <Dialog
            open={sheet}
            title={model.name}
            onDismiss={() => setSheet(false)}
          >
            <div
              className={cn(
                "flex flex-col pb-3 [&_button]:w-full [&_button]:justify-start",
                onTv() ? TV_FORM_ACTIONS : "gap-2 px-4",
              )}
              // Closed as the click bubbles, after the action's own handler:
              // closing on capture removes the button before it is clicked.
              onClick={(event) => {
                if ((event.target as HTMLElement).closest("button"))
                  setSheet(false);
              }}
            >
              {model.actions}
            </div>
          </Dialog>
        </span>
      )}
      {opensIt && model.end === undefined && model.actions === undefined ? (
        <Icon
          name={model.mark ?? "edit"}
          size={20}
          className="mr-2 flex-none text-wv-secondary"
        />
      ) : null}
    </div>
  );
}
