// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
  type Ref,
  type RefObject,
} from "react";
import { createPortal, flushSync } from "react-dom";
import { useLocation } from "react-router";
import { leaveLayers, useBackDismiss } from "@/lib/android-back";
import { goTo, remoteTabs, useRemoteFocusScope } from "@/lib/android-focus";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { jobIds, testIds, tvIds } from "@/next/testids";
import { formatCount } from "../data/format";
import type { ContextMenuEntry } from "./ContextMenu";
import { Icon, type IconName } from "./icons";
import type { TabDefinition } from "./Tabs";
import { onTv, TV_SCALE, TvScroll } from "./tv";

/**
 * The parts of a page beside the TV app's rail: header buttons, tabs, lists,
 * figures, bars, a footer and the panel of a row's actions. No other browser
 * draws any of it.
 *
 * Every strip runs the width of its column, so its ground and rules reach the
 * edge of the screen, and pads what it holds by the safe area (`STRIP`).
 * Sizes count in `--spacing`, as in tv.tsx.
 */
export const STRIP = "px-[var(--wv-safe-x)]";

const TEXT_ROW = "text-[length:calc(var(--spacing)*4.25)]";
const TEXT_BUTTON = "text-[length:calc(var(--spacing)*4.5)]";
const TEXT_SMALL = "text-[length:calc(var(--spacing)*3.75)]";
const ROUND = "rounded-[calc(var(--spacing)*3)]";
const ROUND_BUTTON = "rounded-[calc(var(--spacing)*3.5)]";

/** Puts the remote on `target` as a page opens; focus is left alone in any other browser. */
export function useTvPageFocus(target: RefObject<HTMLElement | null>) {
  useLayoutEffect(() => {
    if (!onTv()) return;
    target.current?.focus({ preventScroll: true });
  }, [target]);
}

const LEFT_ROW = "weaverRow";

/**
 * Notes the line a page is left by, for the way back to it. It is kept with
 * the page's place in the history, which outlives the document: the app may
 * have loaded another by the time the person is back.
 */
export function leaveFromRow(testId: string | null) {
  const { [LEFT_ROW]: _, ...rest } = {
    ...(window.history.state as Record<string, unknown> | null),
  };
  window.history.replaceState(
    testId === null ? rest : { ...rest, [LEFT_ROW]: testId },
    "",
  );
}

/** Notes the control that opens another page, as the line this one is left by. */
export function leaveFromFocus() {
  if (!onTv()) return;
  const line = document.activeElement?.closest("[data-testid]");
  leaveFromRow(line?.getAttribute("data-testid") ?? null);
}

function leftRow(): string | null {
  const row = (window.history.state as Record<string, unknown> | null)?.[
    LEFT_ROW
  ];
  return typeof row === "string" ? row : null;
}

/** Puts the remote on a line of a list, when the list has it. */
export function focusLine(testId: string) {
  const line = document.querySelector<HTMLElement>(
    `[data-testid="${CSS.escape(testId)}"]`,
  );
  // The line is a control itself, or holds the one that opens it.
  const control = line?.matches("button, [tabindex='0']")
    ? line
    : line?.querySelector<HTMLElement>("button");
  if (!control) return false;
  goTo(control);
  return true;
}

/**
 * Puts the remote back on the line its list was left by, once the list has
 * rows, and only while no key was pressed since. `instead` is a line to
 * return to in its place, when the list has it.
 */
export function useReturnToRow(ready: boolean, instead: string | null = null) {
  const returnTo = useEffectEvent((row: string) => {
    if (instead === null || !focusLine(instead)) focusLine(row);
  });
  useLayoutEffect(() => {
    const row = leftRow();
    if (row === null) return;
    if (ready) {
      leaveFromRow(null);
      returnTo(row);
      return;
    }
    const moved = () => leaveFromRow(null);
    document.addEventListener("keydown", moved, true);
    return () => document.removeEventListener("keydown", moved, true);
  }, [ready]);
}

const VIEW = "weaverView";

function keptView(): Record<string, unknown> {
  const view = (window.history.state as Record<string, unknown> | null)?.[VIEW];
  return typeof view === "object" && view !== null
    ? (view as Record<string, unknown>)
    : {};
}

/**
 * State of a page that the TV app still has when the person comes back to it:
 * the tab that was open, how far into a list it was. It is kept as the line
 * the page is left by is. In any other browser it is plain state.
 */
export function useKeptState<T>(
  name: string,
  initial: T,
  isValue: (kept: unknown) => kept is T,
) {
  const state = useState<T>(() => {
    const kept = onTv() ? keptView()[name] : undefined;
    return isValue(kept) ? kept : initial;
  });
  const [value] = state;
  const { key } = useLocation();
  useEffect(() => {
    if (!onTv()) return;
    window.history.replaceState(
      {
        ...(window.history.state as Record<string, unknown> | null),
        [VIEW]: { ...keptView(), [name]: value },
      },
      "",
    );
  }, [key, name, value]);
  return state;
}

/** Whether what was kept is the number of a list's page. */
export function isPageIndex(kept: unknown): kept is number {
  return Number.isSafeInteger(kept) && (kept as number) >= 0;
}

/** A button of the header or of a page's row of actions. */
export function TvAction({
  ref,
  icon,
  onClick,
  tone = "plain",
  disabled,
  testId,
  className,
  children,
}: {
  ref?: Ref<HTMLButtonElement>;
  icon?: IconName;
  onClick: () => void;
  tone?: "plain" | "warn" | "danger";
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
        "flex h-14 flex-none cursor-pointer items-center gap-2.5 bg-wv-button-hover px-5.5 font-semibold whitespace-nowrap",
        TEXT_BUTTON,
        ROUND_BUTTON,
        tone === "warn"
          ? "text-wv-warn"
          : tone === "danger"
            ? "text-wv-error-text"
            : "text-wv-fg",
        disabled && "cursor-default text-wv-disabled",
        className,
      )}
    >
      {icon === undefined ? null : (
        <Icon name={icon} size={22} className="flex-none" />
      )}
      {children}
    </button>
  );
}

export function TvTabs<T extends string>({
  tabs,
  active,
  onSelect,
  testId,
}: {
  tabs: readonly TabDefinition<T>[];
  active: T;
  onSelect: (id: T) => void;
  testId: string;
}) {
  return (
    <div
      className={cn("flex flex-none items-center gap-1.5 py-3", STRIP)}
      data-tv-strip=""
      {...remoteTabs}
    >
      {tabs.map((tab) => (
        <button
          key={tab.id}
          type="button"
          aria-pressed={tab.id === active}
          data-testid={testIds.tab(testId, tab.id)}
          disabled={tab.disabled}
          onClick={() => onSelect(tab.id)}
          className={cn(
            "flex h-11 flex-none cursor-pointer items-center gap-2 px-4 whitespace-nowrap",
            TEXT_BUTTON,
            ROUND,
            tab.id === active
              ? "bg-wv-button-hover font-semibold text-wv-strong"
              : "text-wv-muted disabled:cursor-default disabled:opacity-50",
          )}
        >
          {tab.label}
          {tab.count === undefined ? null : (
            <span
              data-testid={testIds.tabCount(testId, tab.id)}
              className={cn("font-normal text-wv-muted", TEXT_SMALL)}
            >
              {formatCount(tab.count)}
            </span>
          )}
        </button>
      ))}
    </div>
  );
}

/** The list of a page: its ground fills the column, and its rows scroll in it. */
export function TvList({
  testId,
  label,
  children,
}: {
  testId?: string;
  label?: string;
  children: ReactNode;
}) {
  return (
    <TvScroll className="gap-0 border-t border-wv-card-line bg-wv-list">
      <div data-testid={testId} aria-label={label} className="flex flex-col">
        {children}
      </div>
    </TvScroll>
  );
}

/**
 * One line of a list: its rule runs to the edges, what can be pressed keeps
 * inside them.
 */
export function TvLine({
  testId,
  className,
  onSelect,
  children,
  ...rest
}: {
  testId?: string;
  className?: string;
  /** Left out for a line that only says something. */
  onSelect?: () => void;
  children: ReactNode;
  "aria-label"?: string;
}) {
  const body = cn(
    "flex h-16.5 w-full min-w-0 items-center gap-4.5 px-4 text-left",
    TEXT_ROW,
    className,
  );
  return (
    <div
      data-testid={testId}
      className={cn("flex flex-none border-b border-wv-card-line", STRIP)}
    >
      {onSelect === undefined ? (
        <div className={body} {...rest}>
          {children}
        </div>
      ) : (
        <button
          type="button"
          onClick={onSelect}
          className={cn(body, "cursor-pointer")}
          {...rest}
        >
          {children}
        </button>
      )}
    </div>
  );
}

/** A caption over the columns or the rows under it. */
export function TvCaption({ children }: { children: ReactNode }) {
  return (
    <div
      className={cn(
        "flex flex-none items-center gap-4.5 pt-4 pb-2 text-wv-muted [&>*:first-child]:pl-4 [&>*:last-child]:pr-4",
        "text-[length:calc(var(--spacing)*3.5)]",
        STRIP,
      )}
    >
      {children}
    </div>
  );
}

/**
 * What stands in for a list's rows: loading, failed or none. Under a caption
 * it starts where the caption does.
 */
export function TvEmpty({
  captioned = false,
  children,
}: {
  captioned?: boolean;
  children: ReactNode;
}) {
  return (
    <div
      role="status"
      className={cn(
        "flex flex-none items-center justify-between gap-6 py-6 text-wv-muted",
        TEXT_BUTTON,
        STRIP,
      )}
    >
      {captioned ? <span className="pl-4">{children}</span> : children}
    </div>
  );
}

/** The strip under a page: its figures, or its row of actions. */
export function TvFooter({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}) {
  return (
    <div
      data-tv-footer=""
      className={cn(
        "flex flex-none items-center gap-3.5 border-t border-wv-line-strong bg-wv-chrome pt-3 pb-[var(--wv-safe-y)]",
        TEXT_SMALL,
        STRIP,
        className,
      )}
    >
      {children}
    </div>
  );
}

/** Which rows of a paged list are shown, and the way to the others while there are any. */
export function TvPager({
  pageIndex,
  pageCount,
  pageSize,
  total,
  onPage,
  children,
}: {
  pageIndex: number;
  pageCount: number;
  pageSize: number;
  total: number;
  onPage: (next: number) => void;
  /** At the strip's end. */
  children?: ReactNode;
}) {
  const t = useTranslate();
  return (
    <TvFooter>
      <span
        data-testid={testIds.paginationRange}
        className="mr-auto text-wv-muted"
      >
        {total === 0
          ? t("next.pagination.empty")
          : t("next.pagination.range", {
              from: formatCount(pageIndex * pageSize + 1),
              to: formatCount(Math.min(total, (pageIndex + 1) * pageSize)),
              total: formatCount(total),
            })}
      </span>
      {pageCount > 1 ? (
        <>
          <TvAction
            className="h-11"
            disabled={pageIndex === 0}
            testId={testIds.paginationPrevious}
            onClick={() => onPage(pageIndex - 1)}
          >
            {t("action.previous")}
          </TvAction>
          <TvAction
            className="h-11"
            disabled={pageIndex + 1 >= pageCount}
            testId={testIds.paginationNext}
            onClick={() => onPage(pageIndex + 1)}
          >
            {t("action.next")}
          </TvAction>
        </>
      ) : null}
      {children}
    </TvFooter>
  );
}

export interface TvFact {
  id: string;
  label: string;
  value: ReactNode;
  color?: string;
  /** What the figure is of, smaller after it. */
  of?: string;
}

/** Names over figures, four to a line. */
export function TvFacts({ facts }: { facts: readonly TvFact[] }) {
  return (
    <dl
      className={cn(
        "grid flex-none grid-cols-4 gap-x-6 gap-y-4 border-t border-wv-card-line bg-wv-card py-4",
        STRIP,
      )}
    >
      {facts.map((fact) => (
        <div key={fact.id} className="min-w-0" data-tv-fact={fact.id}>
          <dt className="truncate text-[length:calc(var(--spacing)*3.5)] text-wv-muted">
            {fact.label}
          </dt>
          <dd
            className="truncate text-[length:calc(var(--spacing)*5)] font-semibold"
            style={fact.color === undefined ? undefined : { color: fact.color }}
          >
            {fact.value}
            {fact.of === undefined ? null : (
              <span
                className={cn("ml-2 font-normal text-wv-muted", TEXT_SMALL)}
              >
                {fact.of}
              </span>
            )}
          </dd>
        </div>
      ))}
    </dl>
  );
}

export interface TvWork {
  id: string;
  label: string;
  percent: number;
  color: string;
}

/** The kinds of work a job does at once, side by side. */
export function TvWorkBars({ work }: { work: readonly TvWork[] }) {
  return (
    <div className="flex gap-6">
      {work.map((item) => {
        const percent = Math.max(0, Math.min(100, item.percent));
        return (
          <div
            key={item.id}
            data-testid={jobIds.jobProgress(item.id)}
            className="flex min-w-0 flex-1 flex-col gap-1.5"
          >
            <div className={cn("flex justify-between gap-3", TEXT_SMALL)}>
              <span className="truncate text-wv-muted">{item.label}</span>
              <span className="font-semibold tabular-nums">
                {Math.floor(percent)}%
              </span>
            </div>
            <TvBar percent={percent} color={item.color} className="h-1.5" />
          </div>
        );
      })}
    </div>
  );
}

export function TvBar({
  percent,
  color,
  className,
}: {
  percent: number;
  color: string;
  className?: string;
}) {
  return (
    <span
      aria-hidden="true"
      className={cn(
        "block overflow-hidden rounded-[calc(var(--spacing)*0.75)] bg-wv-track",
        className,
      )}
    >
      <span
        className="block h-full"
        style={{
          width: `${Math.max(0, Math.min(100, percent))}%`,
          background: color,
        }}
      />
    </span>
  );
}

/** What a row's panel holds; `onOpen` leaves for the row's own page. */
export interface TvPanelRequest {
  title: string;
  /** What the row is, in a line over its name. */
  note: string;
  /** Why the row is in its state. */
  reason?: string;
  openLabel: string;
  onOpen: () => void;
  entries: readonly ContextMenuEntry[];
}

/**
 * A row's actions, in a panel at the screen's right edge. Back closes a
 * choice's options first, then the panel, and focus returns to the row.
 */
export function TvPanel({
  request,
  onClose,
}: {
  request: TvPanelRequest | null;
  onClose: () => void;
}) {
  return request === null ? null : (
    <OpenPanel request={request} onClose={onClose} />
  );
}

function OpenPanel({
  request,
  onClose,
}: {
  request: TvPanelRequest;
  onClose: () => void;
}) {
  const panel = useRef<HTMLDivElement>(null);
  const [choiceId, setChoiceId] = useState<string | null>(null);
  const choice = request.entries.find(
    (entry) => entry.kind === "choice" && entry.id === choiceId,
  );
  const options = choice?.kind === "choice" ? choice : null;
  useBackDismiss(true, onClose);
  useBackDismiss(options !== null, () => setChoiceId(null));
  useRemoteFocusScope(true, panel);

  // Into a choice's options on the one it holds, and back out onto its entry.
  const left = useRef<string | null>(null);
  useLayoutEffect(() => {
    const at =
      options !== null
        ? (panel.current?.querySelector<HTMLElement>('[aria-checked="true"]') ??
          panel.current?.querySelector<HTMLElement>('[role="menuitemradio"]'))
        : left.current !== null
          ? panel.current?.querySelector<HTMLElement>(
              `[data-testid="${CSS.escape(jobIds.contextMenuItem(left.current))}"]`,
            )
          : null;
    left.current = options?.id ?? null;
    at?.focus({ preventScroll: true });
  }, [options]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      event.preventDefault();
      event.stopPropagation();
      if (options === null) onClose();
      else setChoiceId(null);
    };
    document.addEventListener("keydown", onKeyDown, true);
    return () => document.removeEventListener("keydown", onKeyDown, true);
  }, [options, onClose]);

  /** The panel is gone and focus is back on the row before the choice acts. */
  const choose = (act: () => void) => {
    flushSync(onClose);
    act();
  };

  return createPortal(
    <div
      style={TV_SCALE}
      className="fixed inset-0 z-40 bg-[rgb(8_9_10_/_0.6)] font-wv-ui text-wv-fg"
      onPointerDown={(event) => {
        if (event.target === event.currentTarget) onClose();
      }}
    >
      <div
        ref={panel}
        role="dialog"
        aria-modal="true"
        aria-label={request.title}
        data-testid={jobIds.contextMenu}
        className="absolute inset-y-0 right-0 flex w-105 flex-col gap-4 border-l border-wv-line-strong bg-wv-chrome py-[var(--wv-safe-y)] pr-[var(--wv-safe-x)] pl-7"
      >
        <div className="flex flex-none flex-col gap-1.5 px-4.5 pt-3">
          <div className={cn("truncate text-wv-muted", TEXT_SMALL)}>
            {options === null ? request.note : options.label}
          </div>
          <div className="line-clamp-2 text-[length:calc(var(--spacing)*5)] leading-[1.3] font-semibold [overflow-wrap:anywhere] text-wv-strong">
            {request.title}
          </div>
          {request.reason === undefined || options !== null ? null : (
            <div
              data-testid={tvIds.reason}
              className={cn(
                "line-clamp-3 [overflow-wrap:anywhere] text-wv-fg",
                TEXT_SMALL,
              )}
            >
              {request.reason}
            </div>
          )}
        </div>
        <TvScroll className="gap-1">
          {options !== null ? (
            <div role="menu" aria-label={options.label} className="contents">
              {options.options.map((option) => (
                <PanelItem
                  key={option.value}
                  role="menuitemradio"
                  checked={option.value === options.current}
                  testId={jobIds.contextMenuOption(options.id, option.value)}
                  onClick={() => choose(() => options.onSelect(option.value))}
                >
                  {option.label}
                </PanelItem>
              ))}
            </div>
          ) : (
            <>
              <PanelItem
                icon="go"
                testId={jobIds.contextMenuItem("open")}
                // The panel's own place in the history goes first: the line is
                // noted on the page's, which is the one Back returns to.
                onClick={() => leaveLayers(request.onOpen)}
              >
                {request.openLabel}
              </PanelItem>
              {request.entries.map((entry) => {
                switch (entry.kind) {
                  case "separator":
                    return null;
                  case "action":
                    return (
                      <PanelItem
                        key={entry.id}
                        icon={entry.icon}
                        danger={entry.danger}
                        disabled={entry.disabled}
                        testId={jobIds.contextMenuItem(entry.id)}
                        onClick={() => choose(entry.onSelect)}
                      >
                        {entry.label}
                      </PanelItem>
                    );
                  case "choice":
                    return (
                      <PanelItem
                        key={entry.id}
                        icon={entry.icon}
                        disabled={entry.disabled || entry.options.length === 0}
                        testId={jobIds.contextMenuItem(entry.id)}
                        value={
                          entry.options.find(
                            (option) => option.value === entry.current,
                          )?.label
                        }
                        onClick={() => setChoiceId(entry.id)}
                      >
                        {entry.label}
                      </PanelItem>
                    );
                }
              })}
            </>
          )}
        </TvScroll>
      </div>
    </div>,
    document.body,
  );
}

function PanelItem({
  icon,
  danger = false,
  disabled = false,
  testId,
  value,
  role,
  checked,
  onClick,
  children,
}: {
  icon?: IconName;
  danger?: boolean;
  disabled?: boolean;
  testId: string;
  /** What a choice holds now. */
  value?: string;
  role?: "menuitemradio";
  checked?: boolean;
  onClick: () => void;
  children: ReactNode;
}) {
  return (
    <button
      type="button"
      role={role}
      aria-checked={checked}
      disabled={disabled}
      data-testid={testId}
      onClick={onClick}
      className={cn(
        "flex h-14 flex-none items-center gap-3.5 px-4.5 text-left text-[length:calc(var(--spacing)*4.75)]",
        ROUND,
        disabled
          ? "cursor-default text-wv-disabled"
          : cn("cursor-pointer", danger ? "text-wv-error-text" : "text-wv-fg"),
        checked && "bg-wv-button-hover font-semibold",
      )}
    >
      {icon !== undefined ? (
        <Icon name={icon} size={22} className="flex-none" />
      ) : role === undefined ? (
        // Among entries with an icon, the label still lines up.
        <span className="w-5.5 flex-none" />
      ) : null}
      <span
        className={cn("truncate", value === undefined ? "flex-1" : "flex-none")}
      >
        {children}
      </span>
      {value === undefined ? null : (
        <span
          className={cn(
            "min-w-0 flex-1 truncate text-right text-wv-muted",
            TEXT_ROW,
          )}
        >
          {value}
        </span>
      )}
      {checked ? (
        <Icon name="ticked" size={22} className="flex-none text-wv-accent" />
      ) : null}
    </button>
  );
}
