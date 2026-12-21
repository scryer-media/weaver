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
      options: readonly { value: string; label: string }[];
      onSelect: (value: string) => void;
    }
  | { kind: "separator" };

type ChoiceEntry = Extract<ContextMenuEntry, { kind: "choice" }>;

export interface ContextMenuRequest {
  at: MenuPoint;
  label: string;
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
  "fixed top-0 left-0 z-[60] flex max-h-[calc(100dvh-16px)] w-max min-w-[180px] max-w-[min(320px,calc(100vw-16px))] flex-col overflow-y-auto border border-wv-control bg-wv-chrome shadow-wv-menu outline-none wv-touch:rounded-wv-control wv-touch:py-1";

const ROW =
  "flex flex-none items-center gap-[10px] px-3 py-[9px] text-left text-[12.5px] focus-visible:outline-offset-[-2px] wv-touch:min-h-12 wv-touch:gap-3 wv-touch:px-4 wv-touch:text-[14px]";

function rowClass(danger: boolean, disabled: boolean): string {
  return cn(
    ROW,
    disabled
      ? "cursor-default text-wv-disabled"
      : cn(
          "cursor-pointer hover:bg-wv-menu-hover focus-visible:bg-wv-menu-hover aria-expanded:bg-wv-menu-hover",
          danger ? "text-wv-error-text" : "text-wv-secondary",
        ),
  );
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
            className="h-px flex-none bg-wv-hairline wv-touch:my-1"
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
              if (flyout !== null) setFlyout(null);
            }}
            className={rowClass(entry.danger === true, entry.disabled === true)}
          >
            <EntryLabel entry={entry} icons={icons} />
          </button>
        );
      case "choice": {
        const disabled = entry.disabled === true || entry.options.length === 0;
        const expanded = flyout?.entry.id === entry.id;
        return (
          <button
            key={entry.id}
            type="button"
            role="menuitem"
            aria-haspopup="menu"
            aria-expanded={expanded}
            data-testid={jobIds.contextMenuItem(entry.id)}
            disabled={disabled}
            onClick={(event) =>
              setFlyout({
                entry,
                row: event.currentTarget,
                enter: event.detail === 0,
              })
            }
            onPointerMove={(event) => {
              if (event.pointerType !== "mouse") return;
              if (disabled) {
                if (flyout !== null) setFlyout(null);
                return;
              }
              focusHovered(event);
              if (!expanded)
                setFlyout({ entry, row: event.currentTarget, enter: false });
            }}
            className={rowClass(false, disabled)}
          >
            <EntryLabel entry={entry} icons={icons} />
            <Icon name="next" className="ml-auto flex-none" />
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
        {request.entries.map(renderEntry)}
      </div>
      {flyout === null ? null : (
        <FlyoutMenu
          key={flyout.entry.id}
          flyout={flyout}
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
}: {
  entry: { label: string; icon?: IconName };
  icons: boolean;
}) {
  return (
    <>
      {icons ? (
        <span aria-hidden="true" className="flex w-[14px] flex-none">
          {entry.icon === undefined ? null : <Icon name={entry.icon} />}
        </span>
      ) : null}
      <span className="min-w-0 truncate">{entry.label}</span>
    </>
  );
}

function FlyoutMenu({
  flyout,
  menu,
  onChoose,
}: {
  flyout: Flyout;
  menu: RefObject<HTMLDivElement | null>;
  onChoose: (value: string) => void;
}) {
  const { entry, row } = flyout;
  useLayoutEffect(() => {
    const node = menu.current;
    if (node === null) return;
    const place = placeFlyout(
      row.getBoundingClientRect(),
      { width: node.offsetWidth, height: node.offsetHeight },
      viewport(),
    );
    node.style.left = `${place.x}px`;
    node.style.top = `${place.y}px`;
  }, [menu, row]);
  useLayoutEffect(() => {
    if (flyout.enter && menu.current !== null) focusFirst(menu.current);
  }, [flyout, menu]);

  return (
    <div
      ref={menu}
      role="menu"
      tabIndex={-1}
      aria-label={entry.label}
      className={SURFACE}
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
          className={rowClass(false, false)}
        >
          <span className="min-w-0 truncate">{option.label}</span>
        </button>
      ))}
    </div>
  );
}
