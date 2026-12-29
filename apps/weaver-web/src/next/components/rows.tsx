// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, type ReactNode } from "react";
import { cn } from "@/lib/utils";
import { COLS_CLASS, columnStyle, type Columns } from "./columns";
import { Eyebrow } from "./chrome";
import type { MenuPoint } from "./context-menu-place";
import { Icon, type IconName } from "./icons";

/**
 * The two row shapes the whole UI is built from.
 *
 * `ListRow` is every hairline-separated row that pairs a text block with a
 * right-hand cluster of values — queue rows, provider rows, failure counters,
 * storage volumes, history entries. `FormRow` is the settings equivalent: a
 * label and help text on the left, exactly one control on the right.
 *
 * A `ListRow` wraps rather than truncates its cluster: the text block carries a
 * `flex-basis`, so the values drop to a second line before a host or a path is
 * cut short. A `FormRow` does not wrap; it is two real columns.
 */

/** The controls inside a row that keep their own clicks. */
const ROW_CONTROLS =
  "a, button, input, label, select, textarea, [role=button], [role=checkbox], [role=switch]";

/** What keeps the browser's own menu: a link, and anywhere text is edited. */
const BROWSER_MENU = "a, input, textarea, select, [contenteditable]";

/** Whether the person has text selected in `row`, which the browser's menu copies. */
function textSelectedIn(row: Element): boolean {
  const selection = window.getSelection();
  return (
    selection !== null &&
    !selection.isCollapsed &&
    selection.toString() !== "" &&
    selection.containsNode(row, true)
  );
}

/** A right click on a row, or a press held on it where the browser reports one. */
function menuFromPointer(
  event: React.MouseEvent,
  onMenu: (at: MenuPoint) => void,
) {
  if (
    event.shiftKey ||
    // A dialog the row opened reports through the row, but is not in it.
    !event.currentTarget.contains(event.target as Element) ||
    (event.target as Element).closest(BROWSER_MENU) !== null ||
    textSelectedIn(event.currentTarget)
  )
    return;
  event.preventDefault();
  onMenu({ x: event.clientX, y: event.clientY });
}

/** Shift+F10 or the menu key on the focused row itself; true when it was one. */
function menuFromKey(
  event: React.KeyboardEvent,
  onMenu: ((at: MenuPoint) => void) | undefined,
): boolean {
  if (
    onMenu === undefined ||
    event.target !== event.currentTarget ||
    !(event.key === "ContextMenu" || (event.shiftKey && event.key === "F10"))
  )
    return false;
  event.preventDefault();
  const row = event.currentTarget.getBoundingClientRect();
  onMenu({
    x: Math.min(row.left + 24, row.right),
    y: Math.max(row.bottom - 4, row.top),
  });
  return true;
}

export function ListRow({
  left,
  right,
  lead,
  selected = false,
  picked = false,
  onClick,
  onDoubleClick,
  onMenu,
  density = "comfortable",
  /** Draw the 3px leading rail that marks selection. Queue rows use it. */
  markSelection = false,
  className,
  rightClassName,
  title,
  testId,
}: {
  left: ReactNode;
  right?: ReactNode;
  /** A control ahead of the text block — a row's checkbox. */
  lead?: ReactNode;
  selected?: boolean;
  /** Ticked for a bulk action, which is a different thing from being the row the inspector shows. */
  picked?: boolean;
  onClick?: () => void;
  /** A double click on the row itself; one on a control inside it is that control's. */
  onDoubleClick?: () => void;
  /** Asks for the row's menu: a right click, or Shift+F10 / the ContextMenu key on the focused row. */
  onMenu?: (at: MenuPoint) => void;
  density?: "comfortable" | "compact";
  markSelection?: boolean;
  className?: string;
  /** Over the cluster that holds `right`, for a row that lays it out itself. */
  rightClassName?: string;
  title?: string;
  testId?: string;
}) {
  const interactive = typeof onClick === "function";
  // A button cannot hold another control, so a row with a lead is a div that
  // behaves as one.
  const Element = interactive && lead === undefined ? "button" : "div";

  return (
    <Element
      {...(interactive
        ? lead === undefined
          ? {
              type: "button" as const,
              onClick,
              "aria-pressed": selected,
              onKeyDown: (event: React.KeyboardEvent) => {
                menuFromKey(event, onMenu);
              },
            }
          : {
              role: "button",
              tabIndex: 0,
              onClick,
              "aria-pressed": selected,
              onKeyDown: (event: React.KeyboardEvent) => {
                if (event.target !== event.currentTarget) return;
                if (menuFromKey(event, onMenu)) return;
                if (event.key === "Enter" || event.key === " ") {
                  event.preventDefault();
                  onClick();
                }
              },
            }
        : onMenu === undefined
          ? {}
          : {
              tabIndex: 0,
              onKeyDown: (event: React.KeyboardEvent) => {
                menuFromKey(event, onMenu);
              },
            })}
      onContextMenu={
        onMenu === undefined
          ? undefined
          : (event: React.MouseEvent) => menuFromPointer(event, onMenu)
      }
      onDoubleClick={
        onDoubleClick === undefined
          ? undefined
          : (event: React.MouseEvent) => {
              const control = (event.target as Element).closest(ROW_CONTROLS);
              if (control !== null && control !== event.currentTarget) return;
              onDoubleClick();
            }
      }
      title={title}
      data-testid={testId}
      className={cn(
        "flex w-full flex-wrap items-center gap-x-5 gap-y-[10px] border-b border-wv-hairline text-left",
        markSelection
          ? cn(
              "border-l-[3px] pr-6 pl-[21px]",
              selected ? "border-l-wv-accent" : "border-l-transparent",
            )
          : "px-4 sm:px-6",
        density === "compact" ? "py-2" : "py-[13px]",
        selected
          ? "bg-wv-selected"
          : picked
            ? "bg-wv-row-picked"
            : interactive
              ? "hover:bg-wv-row-hover"
              : "hover:bg-wv-cell-hover",
        interactive && "cursor-pointer",
        className,
      )}
    >
      {lead}
      {left}
      {right === undefined ? null : (
        <div
          className={cn(
            "ml-auto flex flex-none items-center gap-5",
            rightClassName,
          )}
        >
          {right}
        </div>
      )}
    </Element>
  );
}

/** Right-aligned mono value inside a `ListRow` cluster. */
export const ValueCell = memo(function ValueCell({
  children,
  width = 62,
  className,
}: {
  children: ReactNode;
  width?: number;
  className?: string;
}) {
  return (
    <div
      style={{ minWidth: width }}
      className={cn(
        "whitespace-nowrap text-right font-wv-mono text-[12.5px] text-wv-secondary",
        className,
      )}
    >
      {children}
    </div>
  );
});

/**
 * A settings row: a label column and a control column.
 *
 * The label sits directly beside its control, and help text wraps inside the
 * label column, so a long sentence makes the row taller instead of pushing the
 * control onto a line of its own. Both columns are centred on the row.
 *
 * The control column is never narrower than a text field and grows for a wider
 * control, so the text wraps at the same edge from one row to the next. Only a
 * phone-width screen, where a 268px field leaves no room for the label, stacks
 * the control under the text.
 */
export function FormRow({
  label,
  help,
  children,
  htmlFor,
  helpTestId,
  stacked = false,
}: {
  label: ReactNode;
  help?: ReactNode;
  children: ReactNode;
  htmlFor?: string;
  helpTestId?: string;
  /** The control under the label at full width, for one too wide to sit beside it. */
  stacked?: boolean;
}) {
  return (
    <div
      className={cn(
        "grid grid-cols-1 items-center gap-x-6 gap-y-3 border-b border-wv-hairline px-4 py-[14px] hover:bg-wv-cell-hover wv-touch:min-h-[60px] wv-touch:py-3 wv-touch:hover:bg-transparent sm:px-6",
        // On a phone a short control sits at the right of its label, and a
        // field to type in goes under it at full width.
        !stacked &&
          "wv-touch:grid-cols-[minmax(0,1fr)_auto] wv-touch:gap-x-4 wv-touch:has-[input,textarea]:grid-cols-1 sm:grid-cols-[minmax(0,1fr)_minmax(268px,max-content)]",
      )}
    >
      <div className="flex min-w-0 flex-col gap-1">
        <label
          htmlFor={htmlFor}
          className="text-[13.5px] font-medium tracking-[-0.005em] text-wv-fg wv-touch:text-[15px] wv-touch:font-normal"
        >
          {label}
        </label>
        {help === undefined ? null : (
          <div
            data-testid={helpTestId}
            className="text-[12px] leading-[1.45] text-pretty text-wv-muted [overflow-wrap:anywhere]"
          >
            {help}
          </div>
        )}
      </div>
      <div
        className={cn(
          "flex min-w-0 items-center gap-3",
          // On a phone the control sits under the label: a switch or button at
          // the right where a thumb reaches it, a text field across the row.
          !stacked && "justify-end",
          "wv-touch:[&>input]:!w-full wv-touch:[&>select]:!w-full wv-touch:[&>textarea]:!w-full wv-touch:[&>*:has(input,textarea)]:!w-full",
        )}
      >
        {children}
      </div>
    </div>
  );
}

/**
 * A hairline grid table.
 *
 * `columns` carries the handoff's exact tracks
 * (`minmax(0,1fr) 92px 110px 150px 44px`), optionally as one set per width.
 * Header cells are eyebrows; body cells truncate.
 */
export function DataTable({
  columns,
  headers,
  children,
}: {
  columns: Columns;
  headers: readonly ReactNode[];
  children: ReactNode;
}) {
  return (
    <div className="flex flex-col">
      <div
        className={cn(
          COLS_CLASS,
          "grid items-center gap-5 border-b border-wv-hairline px-4 py-2 sm:px-6",
        )}
        style={columnStyle(columns)}
      >
        {headers.map((header, index) => (
          <Eyebrow key={index} tone="rail" className="truncate">
            {header}
          </Eyebrow>
        ))}
      </div>
      {children}
    </div>
  );
}

export function DataTableRow({
  columns,
  children,
  onClick,
  className,
}: {
  columns: Columns;
  children: ReactNode;
  onClick?: () => void;
  className?: string;
}) {
  return (
    <div
      {...(onClick ? { role: "button", tabIndex: 0, onClick } : {})}
      onKeyDown={
        onClick
          ? (event) => {
              if (event.key === "Enter" || event.key === " ") {
                event.preventDefault();
                onClick();
              }
            }
          : undefined
      }
      className={cn(
        COLS_CLASS,
        "grid items-center gap-5 border-b border-wv-hairline px-4 py-3 text-[13px] text-wv-fg hover:bg-wv-cell-hover sm:px-6",
        onClick && "cursor-pointer",
        className,
      )}
      style={columnStyle(columns)}
    >
      {children}
    </div>
  );
}

/**
 * A column-ruled list: one `columns` template shared by a header strip and
 * every row under it.
 *
 * `DataTable` above is the settings table — comfortable rows, a light header.
 * This pair is the denser one the list screens use, where the columns are
 * fixed tracks (a 26px checkbox, a 64px size) and the rows are grouped,
 * selectable and clickable. Padding and borders stay with the caller: history
 * rows are separated below, a job's file rows above.
 */
export function GridHeader({
  columns,
  cells,
  cellClassNames,
  gap = 12,
  className,
}: {
  columns: Columns;
  cells: readonly ReactNode[];
  /**
   * Per-cell classes, positional with `cells`. A table whose `columns` drop
   * tracks on a narrow screen hides the matching header cells through this —
   * the wrapper below is the grid child, so a class on the cell's own content
   * would leave an empty track behind.
   */
  cellClassNames?: readonly (string | undefined)[];
  gap?: number;
  className?: string;
}) {
  return (
    <div
      className={cn(
        COLS_CLASS,
        "grid h-[28px] flex-none items-center border-b border-wv-line-strong bg-wv-section px-4 sm:px-[22px]",
        className,
      )}
      style={columnStyle(columns, { gap })}
    >
      {cells.map((cell, index) =>
        cell === null || cell === undefined || cell === "" ? (
          <span key={index} className={cellClassNames?.[index]} />
        ) : (
          <Eyebrow
            key={index}
            className={cn(
              "truncate text-[10.5px] tracking-[0.12em] text-wv-note",
              cellClassNames?.[index],
            )}
          >
            {cell}
          </Eyebrow>
        ),
      )}
    </div>
  );
}

const ROW_ICON =
  "wv-hit flex size-7 flex-none items-center justify-center border border-transparent";
const ROW_ICON_ON = "cursor-pointer hover:border-wv-control hover:bg-wv-button";

/** A `RowIconButton` that leads to an address outside Weaver, in a new tab. */
export function RowIconLink({
  icon,
  label,
  href,
  className,
  testId,
}: {
  icon: IconName;
  /** Accessible name and tooltip. */
  label: string;
  href: string;
  className?: string;
  testId?: string;
}) {
  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      title={label}
      aria-label={label}
      data-testid={testId}
      className={cn(
        ROW_ICON,
        ROW_ICON_ON,
        "text-wv-muted hover:text-wv-fg",
        className,
      )}
    >
      <Icon name={icon} size={15} />
    </a>
  );
}

/**
 * A 28px icon action inside a row. Neither its click nor the keys that press
 * it reach the row, so acting on a row never also opens it.
 */
export function RowIconButton({
  icon,
  label,
  danger = false,
  disabled = false,
  pressed,
  menuOpen,
  className,
  testId,
  onClick,
}: {
  icon: IconName;
  /** Accessible name and tooltip. */
  label: string;
  danger?: boolean;
  disabled?: boolean;
  /** Whether what it turns on and off is on; left out of any other action. */
  pressed?: boolean;
  /** Whether the menu it opens is open; left out of any other action. */
  menuOpen?: boolean;
  className?: string;
  testId?: string;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      title={label}
      aria-label={label}
      aria-pressed={pressed}
      aria-haspopup={menuOpen === undefined ? undefined : "menu"}
      aria-expanded={menuOpen}
      data-wv-menu-trigger={menuOpen === undefined ? undefined : ""}
      data-testid={testId}
      disabled={disabled}
      onClick={(event) => {
        event.stopPropagation();
        onClick();
      }}
      onKeyDown={(event) => {
        if (event.key === "Enter" || event.key === " ") event.stopPropagation();
      }}
      className={cn(
        ROW_ICON,
        pressed ? "text-wv-accent" : "text-wv-muted",
        disabled
          ? "cursor-default opacity-40"
          : cn(
              ROW_ICON_ON,
              danger ? "hover:text-wv-error" : "hover:text-wv-fg",
            ),
        className,
      )}
    >
      <Icon
        name={icon}
        size={15}
        className={pressed ? "fill-current" : undefined}
      />
    </button>
  );
}

export function GridRow({
  columns,
  gap = 12,
  selected = false,
  onClick,
  onMenu,
  title,
  className,
  children,
  testId,
}: {
  columns: Columns;
  gap?: number;
  selected?: boolean;
  onClick?: () => void;
  /** Asks for the row's menu: a right click, or Shift+F10 / the ContextMenu key on the focused row. */
  onMenu?: (at: MenuPoint) => void;
  title?: string;
  className?: string;
  children: ReactNode;
  testId?: string;
}) {
  const interactive = typeof onClick === "function";
  return (
    <div
      data-testid={testId}
      {...(interactive
        ? {
            role: "button",
            tabIndex: 0,
            onClick,
            onKeyDown: (event: React.KeyboardEvent) => {
              if (menuFromKey(event, onMenu)) return;
              if (event.key === "Enter" || event.key === " ") {
                event.preventDefault();
                onClick();
              }
            },
          }
        : onMenu === undefined
          ? {}
          : {
              tabIndex: 0,
              onKeyDown: (event: React.KeyboardEvent) => {
                menuFromKey(event, onMenu);
              },
            })}
      onContextMenu={
        onMenu === undefined
          ? undefined
          : (event: React.MouseEvent) => menuFromPointer(event, onMenu)
      }
      title={title}
      className={cn(
        COLS_CLASS,
        "grid min-w-0 items-center",
        interactive && "cursor-pointer hover:bg-wv-row-hover",
        selected && "bg-wv-row-picked",
        className,
      )}
      style={columnStyle(columns, { gap })}
    >
      {children}
    </div>
  );
}

/** A truncating table cell; `mono` for hosts, paths and every machine value. */
export function Cell({
  children,
  mono = false,
  className,
  title,
  testId,
}: {
  children: ReactNode;
  mono?: boolean;
  className?: string;
  title?: string;
  testId?: string;
}) {
  return (
    <div
      data-testid={testId}
      title={title}
      className={cn(
        "min-w-0 truncate",
        mono ? "font-wv-mono text-[12.5px]" : "text-[13px]",
        className,
      )}
    >
      {children}
    </div>
  );
}
