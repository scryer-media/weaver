// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
  type ReactNode,
  type RefObject,
} from "react";
import { createPortal, flushSync } from "react-dom";
import { useBackDismiss } from "@/lib/android-back";
import { useRemoteFocusScope } from "@/lib/android-focus";
import { cn } from "@/lib/utils";
import { jobIds } from "@/next/testids";
import { placeFlyout, placeMenu, type MenuPoint } from "./context-menu-place";
import { Icon, type IconName } from "./icons";

export type { MenuPoint } from "./context-menu-place";

export type ContextMenuEntry =
  | {
      kind: "action";
      id: string;
      label: string;
      icon?: IconName;
      danger?: boolean;
      disabled?: boolean;
      onSelect: () => void;
    }
  | {
      kind: "choice";
      id: string;
      label: string;
      icon?: IconName;
      disabled?: boolean;
      /** The value held now: its option is ticked, and named on the row. */
      current?: string;
      options: readonly { value: string; label: string }[];
      onSelect: (value: string) => void;
    }
  | { kind: "separator" };

type ChoiceEntry = Extract<ContextMenuEntry, { kind: "choice" }>;

export interface ContextMenuRequest {
  at: MenuPoint;
  label: string;
  /** What the menu is of, shown at its head: a row's name, or how many are picked. */
  heading?: string;
  entries: readonly ContextMenuEntry[];
}

/**
 * One menu for a page, opened at a point: a right click on a row, or the menu
 * key. The page renders `menu` once and calls `open` with what the row offers.
 */
export function useContextMenu(): {
  /** Opens the menu; a second call replaces the open one. Empty entries opens nothing. */
  open: (request: ContextMenuRequest) => void;
  close: () => void;
  /** Render once in the page. */
  menu: ReactNode;
} {
  const [shown, setShown] = useState<{
    key: number;
    request: ContextMenuRequest;
  } | null>(null);
  // Each opening is a menu of its own, so that a second one is placed and
  // focused anew.
  const opened = useRef(0);
  const open = useCallback((request: ContextMenuRequest) => {
    opened.current += 1;
    const key = opened.current;
    setShown(
      request.entries.some((entry) => entry.kind !== "separator")
        ? { key, request }
        : null,
    );
  }, []);
  const close = useCallback(() => setShown(null), []);
  return {
    open,
    close,
    menu:
      shown === null ? null : (
        <OpenMenu key={shown.key} request={shown.request} onClose={close} />
      ),
  };
}

/** Over everything the page draws, an open dialog included. */
const SURFACE =
  "wv-menu-in fixed top-0 left-0 z-[60] flex max-h-[calc(100dvh-16px)] w-max min-w-[212px] max-w-[min(320px,calc(100vw-16px))] flex-col overflow-y-auto overscroll-contain border border-wv-line-strong bg-wv-chrome p-1 shadow-wv-popup outline-none wv-touch:min-w-[240px] wv-touch:rounded-wv-control wv-touch:p-1.5";

const ROW =
  "group flex h-8 flex-none items-center gap-[10px] px-[10px] text-left text-[12.5px] outline-none wv-touch:h-12 wv-touch:gap-3 wv-touch:rounded-wv-chip wv-touch:px-3 wv-touch:text-[14px]";

// The highlight follows focus, and the mouse takes focus with it, so a row
// under the pointer and one reached by a key are never both lit.
function rowClass(danger: boolean, disabled: boolean): string {
  return cn(
    ROW,
    disabled
      ? "cursor-default text-wv-disabled"
      : danger
        ? "cursor-pointer text-wv-error-text focus:bg-wv-danger-bg"
        : "cursor-pointer text-wv-secondary focus:bg-wv-menu-hover focus:text-wv-strong aria-expanded:bg-wv-menu-hover aria-expanded:text-wv-strong",
  );
}

/** How long the pointer rests on another row before an open flyout gives way to it. */
const FLYOUT_REST_MS = 140;

/** The corner a menu grows from: the one nearest what it was opened at. */
function origin(right: boolean, bottom: boolean): string {
  return `${bottom ? "bottom" : "top"} ${right ? "right" : "left"}`;
}

function viewport() {
  return { width: window.innerWidth, height: window.innerHeight };
}

/** The entries of one menu that can be chosen, top to bottom. */
function choosable(menu: HTMLElement): HTMLElement[] {
  return Array.from(
    menu.querySelectorAll<HTMLElement>('[role="menuitem"]:not([disabled])'),
  );
}

/** Focus on the first entry, or on the menu itself when none can be chosen. */
function focusFirst(menu: HTMLElement) {
  (choosable(menu)[0] ?? menu).focus({ preventScroll: true });
}

/** The entry a key moves to in `menu`, or null for a key that moves nowhere. */
function movedTo(menu: HTMLElement, key: string): HTMLElement | null {
  const items = choosable(menu);
  const at = items.findIndex((item) => item === document.activeElement);
  switch (key) {
    case "ArrowDown":
      return items[(at + 1) % items.length] ?? null;
    case "ArrowUp":
      return items[(at <= 0 ? items.length : at) - 1] ?? null;
    case "Home":
      return items[0] ?? null;
    case "End":
      return items[items.length - 1] ?? null;
    default:
      return null;
  }
}

/** The mouse takes focus with it, so the arrows go on from where it is. */
function focusHovered(event: ReactPointerEvent<HTMLElement>) {
  if (document.activeElement !== event.currentTarget)
    event.currentTarget.focus({ preventScroll: true });
}

interface Flyout {
  entry: ChoiceEntry;
  /** The row it belongs to. */
  row: HTMLElement;
  /** Opened by a key, so focus goes into it. */
  enter: boolean;
}

function OpenMenu({
  request,
  onClose,
}: {
  request: ContextMenuRequest;
  onClose: () => void;
}) {
  const layer = useRef<HTMLDivElement>(null);
  const top = useRef<HTMLDivElement>(null);
  const side = useRef<HTMLDivElement>(null);
  const opener = useRef<HTMLElement | null>(null);
  const [flyout, setFlyout] = useState<Flyout | null>(null);

  // What had focus is noted before anything moves it.
  useLayoutEffect(() => {
    opener.current =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
  }, []);
  // In the Android app Back shuts the menu as Escape does, and a remote's
  // focus stays inside it. Its hold on focus has to end before focus is given
  // back below, so it comes first.
  useBackDismiss(true, onClose);
  useRemoteFocusScope(true, layer);

  const { at } = request;
  useLayoutEffect(() => {
    const node = top.current;
    const own = layer.current;
    if (node === null || own === null) return;
    const place = placeMenu(
      at,
      { width: node.offsetWidth, height: node.offsetHeight },
      viewport(),
    );
    node.style.left = `${place.x}px`;
    node.style.top = `${place.y}px`;
    node.style.transformOrigin = origin(place.x < at.x - 1, place.y < at.y - 1);
    focusFirst(node);
    return () => {
      const focused = document.activeElement;
      // Focus that has already gone elsewhere is left there.
      if (
        focused !== null &&
        focused !== document.body &&
        !own.contains(focused)
      )
        return;
      if (opener.current?.isConnected)
        opener.current.focus({ preventScroll: true });
    };
  }, [at]);

  // The way to a flyout crosses the rows under its own: one of them takes
  // over only once the pointer rests on it.
  const rest = useRef<number | null>(null);
  const keepFlyout = () => {
    if (rest.current !== null) window.clearTimeout(rest.current);
    rest.current = null;
  };
  useEffect(() => keepFlyout, []);
  const hoverFlyout = (next: Flyout | null) => {
    keepFlyout();
    if (flyout === null) {
      if (next !== null) setFlyout(next);
      return;
    }
    if (next?.entry.id === flyout.entry.id) return;
    rest.current = window.setTimeout(() => setFlyout(next), FLYOUT_REST_MS);
  };

  const leaveFlyout = (open: Flyout) => {
    open.row.focus({ preventScroll: true });
    setFlyout(null);
  };

  useEffect(() => {
    const outside = (event: Event) =>
      !(event.target instanceof Node && layer.current?.contains(event.target));
    const onOutside = (event: Event) => {
      if (outside(event)) onClose();
    };
    // Escape shuts the menu and nothing behind it, heard before the inspector
    // or dialog that would otherwise close with it.
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      event.preventDefault();
      event.stopPropagation();
      if (flyout !== null && side.current?.contains(document.activeElement)) {
        flyout.row.focus({ preventScroll: true });
        setFlyout(null);
      } else {
        onClose();
      }
    };
    document.addEventListener("pointerdown", onOutside, true);
    document.addEventListener("keydown", onKeyDown, true);
    window.addEventListener("scroll", onOutside, true);
    window.addEventListener("blur", onClose);
    window.addEventListener("resize", onClose);
    return () => {
      document.removeEventListener("pointerdown", onOutside, true);
      document.removeEventListener("keydown", onKeyDown, true);
      window.removeEventListener("scroll", onOutside, true);
      window.removeEventListener("blur", onClose);
      window.removeEventListener("resize", onClose);
    };
  }, [flyout, onClose]);

  /** The menu is gone and focus is back before the choice acts. */
  const choose = (act: () => void) => {
    flushSync(onClose);
    act();
  };

  const onKeyDown = (event: ReactKeyboardEvent) => {
    // The page's own shortcuts are not for a key pressed in the menu.
    event.stopPropagation();
    if (event.key === "Tab") {
      event.preventDefault();
      onClose();
      return;
    }
    // A key still held from opening something does not choose in it.
    if (event.repeat && (event.key === "Enter" || event.key === " ")) {
      event.preventDefault();
      return;
    }
    const inFlyout =
      side.current?.contains(document.activeElement) === true
        ? side.current
        : null;
    const menu = inFlyout ?? top.current;
    if (menu === null) return;
    if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
      event.preventDefault();
      if (inFlyout === null && event.key === "ArrowRight") {
        // A choice's own click opens it, and goes into it when no mouse did.
        const row = document.activeElement;
        if (
          row instanceof HTMLElement &&
          row.getAttribute("aria-haspopup") === "menu"
        )
          row.click();
      } else if (inFlyout !== null && event.key === "ArrowLeft" && flyout) {
        leaveFlyout(flyout);
      }
      return;
    }
    const next = movedTo(menu, event.key);
    if (next === null) return;
    event.preventDefault();
    next.focus();
    if (inFlyout === null) setFlyout(null);
  };

  const icons = request.entries.some(
    (entry) => entry.kind !== "separator" && entry.icon !== undefined,
  );

  const renderEntry = (entry: ContextMenuEntry, index: number): ReactNode => {
    switch (entry.kind) {
      case "separator":
        return (
          <div
            key={`separator-${index}`}
            role="separator"
            className="-mx-1 my-1 h-px flex-none bg-wv-hairline wv-touch:-mx-1.5"
          />
        );
      case "action":
        return (
          <button
            key={entry.id}
            type="button"
            role="menuitem"
            data-testid={jobIds.contextMenuItem(entry.id)}
            disabled={entry.disabled}
            onClick={() => choose(entry.onSelect)}
            onPointerMove={(event) => {
              if (event.pointerType !== "mouse") return;
              if (!entry.disabled) focusHovered(event);
              if (flyout !== null && rest.current === null) hoverFlyout(null);
            }}
            onPointerLeave={keepFlyout}
            className={rowClass(entry.danger === true, entry.disabled === true)}
          >
            <EntryLabel
              entry={entry}
              icons={icons}
              danger={entry.danger === true}
            />
          </button>
        );
      case "choice": {
        const disabled = entry.disabled === true || entry.options.length === 0;
        const expanded = flyout?.entry.id === entry.id;
        const held = entry.options.find(
          (option) => option.value === entry.current,
        )?.label;
        return (
          <button
            key={entry.id}
            type="button"
            role="menuitem"
            aria-haspopup="menu"
            aria-expanded={expanded}
            data-testid={jobIds.contextMenuItem(entry.id)}
            disabled={disabled}
            onClick={(event) => {
              keepFlyout();
              setFlyout({
                entry,
                row: event.currentTarget,
                enter: event.detail === 0,
              });
            }}
            onPointerMove={(event) => {
              if (event.pointerType !== "mouse") return;
              if (disabled) {
                if (flyout !== null && rest.current === null) hoverFlyout(null);
                return;
              }
              focusHovered(event);
              if (expanded) keepFlyout();
              else if (rest.current === null)
                hoverFlyout({ entry, row: event.currentTarget, enter: false });
            }}
            onPointerLeave={keepFlyout}
            className={rowClass(false, disabled)}
          >
            <EntryLabel entry={entry} icons={icons} />
            <span className="ml-auto flex min-w-0 flex-none items-center gap-[6px] pl-4">
              {held === undefined ? null : (
                <span className="max-w-[96px] truncate font-wv-mono text-[11px] text-wv-faint">
                  {held}
                </span>
              )}
              <Icon name="next" size={13} className="flex-none text-wv-faint" />
            </span>
          </button>
        );
      }
    }
  };

  return createPortal(
    <div
      ref={layer}
      onKeyDown={onKeyDown}
      // The page this is rendered in would hear these as its own.
      onClick={(event) => event.stopPropagation()}
      onPointerDown={(event) => event.stopPropagation()}
      onContextMenu={(event) => {
        event.preventDefault();
        event.stopPropagation();
      }}
    >
      <div
        ref={top}
        role="menu"
        tabIndex={-1}
        aria-label={request.label}
        data-testid={jobIds.contextMenu}
        className={SURFACE}
        onScroll={() => {
          // The row has moved from beside its flyout.
          if (!side.current?.contains(document.activeElement)) setFlyout(null);
        }}
      >
        {request.heading === undefined ? null : (
          <>
            <div
              aria-hidden="true"
              className="flex-none truncate px-[10px] pt-[6px] pb-[7px] text-[11.5px] text-wv-muted wv-touch:px-3 wv-touch:text-[13px]"
            >
              {request.heading}
            </div>
            <div className="-mx-1 mb-1 h-px flex-none bg-wv-hairline wv-touch:-mx-1.5" />
          </>
        )}
        {request.entries.map(renderEntry)}
      </div>
      {flyout === null ? null : (
        <FlyoutMenu
          key={flyout.entry.id}
          flyout={flyout}
          beside={top}
          onStay={keepFlyout}
          menu={side}
          onChoose={(value) => choose(() => flyout.entry.onSelect(value))}
        />
      )}
    </div>,
    document.body,
  );
}

/** An entry's icon and wording; every row keeps the icon's place when any has one. */
function EntryLabel({
  entry,
  icons,
  danger = false,
}: {
  entry: { label: string; icon?: IconName };
  icons: boolean;
  danger?: boolean;
}) {
  return (
    <>
      {icons ? (
        <span
          aria-hidden="true"
          className={cn(
            "flex w-[15px] flex-none",
            !danger &&
              "text-wv-faint group-focus:text-wv-fg group-disabled:text-wv-disabled group-aria-expanded:text-wv-fg",
          )}
        >
          {entry.icon === undefined ? null : (
            <Icon name={entry.icon} size={15} />
          )}
        </span>
      ) : null}
      <span className="min-w-0 truncate">{entry.label}</span>
    </>
  );
}

/** How far a flyout sits over the menu it opens from. */
const FLYOUT_OVERLAP_PX = 3;
/** The padding above a menu's first row. */
const FLYOUT_INSET_PX = 4;

function FlyoutMenu({
  flyout,
  beside,
  onStay,
  menu,
  onChoose,
}: {
  flyout: Flyout;
  /** The menu it opens from. */
  beside: RefObject<HTMLDivElement | null>;
  /** The pointer is in it, so it stays. */
  onStay: () => void;
  menu: RefObject<HTMLDivElement | null>;
  onChoose: (value: string) => void;
}) {
  const { entry, row } = flyout;
  useLayoutEffect(() => {
    const node = menu.current;
    if (node === null) return;
    // Read from the layout, not from what is drawn: the menu may still be
    // growing into place.
    const parent = beside.current;
    const box = row.getBoundingClientRect();
    const from =
      parent === null
        ? box
        : {
            left: parent.offsetLeft,
            right: parent.offsetLeft + parent.offsetWidth,
            top:
              parent.offsetTop +
              parent.clientTop +
              row.offsetTop -
              parent.scrollTop,
          };
    // Over the menu's edge by a little, with its first option level with the row.
    const place = placeFlyout(
      {
        left: from.left + FLYOUT_OVERLAP_PX,
        right: from.right - FLYOUT_OVERLAP_PX,
        top: from.top - node.clientTop - FLYOUT_INSET_PX,
      },
      { width: node.offsetWidth, height: node.offsetHeight },
      viewport(),
    );
    node.style.left = `${place.x}px`;
    node.style.top = `${place.y}px`;
    node.style.transformOrigin = origin(place.x < from.left, false);
  }, [beside, menu, row]);
  useLayoutEffect(() => {
    if (flyout.enter && menu.current !== null) focusFirst(menu.current);
  }, [flyout, menu]);

  return (
    <div
      ref={menu}
      role="menu"
      tabIndex={-1}
      aria-label={entry.label}
      onPointerEnter={onStay}
      className={cn(SURFACE, "min-w-[168px]")}
    >
      {entry.options.map((option) => (
        <button
          key={option.value}
          type="button"
          role="menuitem"
          data-testid={jobIds.contextMenuOption(entry.id, option.value)}
          onClick={() => onChoose(option.value)}
          onPointerMove={(event) => {
            if (event.pointerType === "mouse") focusHovered(event);
          }}
          aria-current={option.value === entry.current ? "true" : undefined}
          className={rowClass(false, false)}
        >
          {entry.current === undefined ? null : (
            <span aria-hidden="true" className="flex w-[15px] flex-none">
              {option.value === entry.current ? (
                <Icon name="ticked" size={15} className="text-wv-accent" />
              ) : null}
            </span>
          )}
          <span className="min-w-0 truncate">{option.label}</span>
        </button>
      ))}
    </div>
  );
}
