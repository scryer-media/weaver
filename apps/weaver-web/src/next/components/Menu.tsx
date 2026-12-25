// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, type CSSProperties, type ReactNode } from "react";
import { useBackDismiss } from "@/lib/android-back";
import { useRemoteFocusScope } from "@/lib/android-focus";
import { cn } from "@/lib/utils";
import { Icon } from "./icons";
import { TvScroll } from "./tv";
import { onTv, STRIP, TV_ITEM, TvBack, TvFrame } from "./tv-frame";

/**
 * The one floating surface in the design system.
 *
 * Sort, Storage and every Select share it, which is why it carries the only
 * shadow in the redesign. Positioning is left to the caller through
 * `className` — the menus sit at fixed offsets from their triggers rather than
 * being anchored dynamically, matching the handoff's `top: 44px; left: 24px`
 * and `top: 26px; right: 0`.
 *
 * In the TV app a menu is a whole screen under its label; only a list of
 * suggestions, which its field keeps the focus of, stays where it is placed.
 */
export function Menu({
  open,
  onDismiss,
  className,
  children,
  label,
  style,
  listId,
  testId,
}: {
  open: boolean;
  onDismiss: () => void;
  className?: string;
  /** Placement worked out at runtime, for a menu that cannot sit at a fixed offset. */
  style?: CSSProperties;
  children: ReactNode;
  label: string;
  /** The id of a list of suggestions, made of `MenuOption`s: focus stays in the field they are for. */
  listId?: string;
  testId?: string;
}) {
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) {
      return;
    }
    const onPointerDown = (event: PointerEvent) => {
      const node = ref.current;
      // The trigger lives outside the menu, so a pointerdown on it would both
      // dismiss here and toggle there, leaving the menu shut on every click.
      // Ignoring the trigger's own subtree keeps the toggle authoritative.
      if (
        node &&
        !node.contains(event.target as Node) &&
        !(event.target as HTMLElement).closest?.("[data-wv-menu-trigger]")
      ) {
        onDismiss();
      }
    };
    // Escape shuts the menu and nothing behind it: heard first and kept from
    // the dialog the menu is open in, which would otherwise close with it.
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.stopPropagation();
        onDismiss();
      }
    };
    document.addEventListener("pointerdown", onPointerDown, true);
    document.addEventListener("keydown", onKeyDown, true);
    return () => {
      document.removeEventListener("pointerdown", onPointerDown, true);
      document.removeEventListener("keydown", onKeyDown, true);
    };
  }, [onDismiss, open]);
  // In the Android app Back shuts the menu as Escape does, and a remote's
  // focus starts on its first entry and goes back to its trigger.
  useBackDismiss(open, onDismiss);
  useRemoteFocusScope(open && listId === undefined, ref);

  if (!open) {
    return null;
  }

  if (listId === undefined && onTv()) {
    return (
      <TvFrame
        ref={ref}
        role="menu"
        title={label}
        testId={testId}
        bar={<TvBack onClick={onDismiss} />}
      >
        <TvScroll className={cn("gap-1", STRIP)}>{children}</TvScroll>
      </TvFrame>
    );
  }

  return (
    <div
      ref={ref}
      id={listId}
      role={listId === undefined ? "menu" : "listbox"}
      // A press in a list of suggestions does not take focus from the field.
      onMouseDown={
        listId === undefined ? undefined : (event) => event.preventDefault()
      }
      data-testid={testId}
      aria-label={label}
      style={style}
      className={cn(
        "absolute z-20 flex flex-col border border-wv-control bg-wv-chrome shadow-wv-menu wv-touch:overflow-hidden wv-touch:rounded-wv-control wv-touch:py-1",
        className,
      )}
    >
      {children}
    </div>
  );
}

/** What every entry of a menu is drawn as. */
const ENTRY =
  "flex cursor-pointer items-baseline gap-5 px-3 py-[9px] text-left text-[12.5px] hover:bg-wv-menu-hover wv-touch:min-h-12 wv-touch:items-center wv-touch:px-4 wv-touch:text-[14px]";

export function MenuItem({
  selected,
  onSelect,
  children,
  className,
  testId,
  action = false,
}: {
  selected?: boolean;
  onSelect: () => void;
  children: ReactNode;
  className?: string;
  testId?: string;
  /** A command rather than a choice: a plain `menuitem` that is never checked. */
  action?: boolean;
}) {
  const tv = onTv();
  return (
    <button
      type="button"
      role={action ? "menuitem" : "menuitemradio"}
      data-testid={testId}
      aria-checked={action ? undefined : selected}
      onClick={onSelect}
      className={
        tv
          ? cn(TV_ITEM, selected && "bg-wv-button-hover font-semibold")
          : cn(
              ENTRY,
              selected ? "bg-wv-selected text-wv-strong" : "text-wv-secondary",
              className,
            )
      }
    >
      {children}
      {tv && selected ? (
        <Icon
          name="ticked"
          size={22}
          className="ml-auto flex-none text-wv-accent"
        />
      ) : null}
    </button>
  );
}

/**
 * A suggestion for a field that keeps focus: marked by the field's own keys,
 * and out of the way of Tab.
 */
export function MenuOption({
  id,
  active,
  onSelect,
  children,
  testId,
}: {
  id: string;
  active: boolean;
  onSelect: () => void;
  children: ReactNode;
  testId?: string;
}) {
  return (
    <button
      id={id}
      type="button"
      role="option"
      tabIndex={-1}
      data-testid={testId}
      aria-selected={active}
      onClick={onSelect}
      className={cn(
        ENTRY,
        "flex-none",
        active ? "bg-wv-selected text-wv-strong" : "text-wv-secondary",
      )}
    >
      {children}
    </button>
  );
}

/**
 * An entry that is ticked or not, for a menu where several can be chosen. It
 * leads with the selection square a list row has, and choosing it leaves the
 * menu open.
 */
export function MenuCheckItem({
  checked,
  onToggle,
  children,
  className,
  testId,
}: {
  checked: boolean;
  onToggle: () => void;
  children: ReactNode;
  className?: string;
  testId?: string;
}) {
  const tv = onTv();
  return (
    <button
      type="button"
      role="menuitemcheckbox"
      data-testid={testId}
      aria-checked={checked}
      onClick={onToggle}
      className={cn(
        tv
          ? TV_ITEM
          : "flex cursor-pointer items-center gap-[10px] px-3 py-[9px] text-left text-[12.5px] hover:bg-wv-menu-hover wv-touch:min-h-12 wv-touch:gap-3 wv-touch:px-4 wv-touch:text-[14px]",
        checked ? "text-wv-strong" : "text-wv-secondary",
        className,
      )}
    >
      <span
        aria-hidden="true"
        className={cn(
          tv ? "size-5.5" : "size-3.5",
          "flex-none border wv-touch:size-5 wv-touch:rounded-[5px] wv-touch:border-[1.5px]",
          checked ? "!border-wv-accent bg-wv-accent" : "!border-wv-faint",
        )}
      />
      {children}
    </button>
  );
}
