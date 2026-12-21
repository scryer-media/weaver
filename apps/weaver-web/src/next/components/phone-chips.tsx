// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { cn } from "@/lib/utils";
import { Icon } from "./icons";
import { Menu, MenuItem } from "./Menu";
import { testIds } from "../testids";

const CHIP =
  "wv-tap flex h-9 flex-none cursor-pointer items-center gap-2 rounded-wv-chip border px-[14px] text-[13px] whitespace-nowrap";
/** A chip that is not the chosen one, or one that acts rather than filters. */
export const CHIP_IDLE = `${CHIP} border-wv-control text-wv-secondary`;

/**
 * A list's tabs as a row of chips, for a phone: `lead` before them, such as a
 * filter in force, and `sort` at the end. `name` keys the test ids, as the
 * wide tabs' do. The chips scroll and the sort stays put at the row's end, so
 * it is in reach however narrow the list; the chips fade out ahead of it.
 */
export function PhoneChips<Id extends string>({
  name,
  tabs,
  active,
  onSelect,
  lead,
  sort,
  className = "-mx-3 pt-2 pb-1",
}: {
  name: string;
  tabs: readonly { id: Id; label: string; count?: number }[];
  active: Id;
  onSelect: (id: Id) => void;
  lead?: ReactNode;
  sort?: ReactNode;
  /** Its place: by default it sits in a list's padded column. */
  className?: string;
}) {
  const chips = (
    <>
      {lead}
      {tabs.map((tab) => {
        const chosen = tab.id === active;
        return (
          <button
            key={tab.id}
            type="button"
            aria-pressed={chosen}
            data-testid={testIds.tab(name, tab.id)}
            onClick={() => onSelect(tab.id)}
            className={cn(
              CHIP,
              chosen
                ? "border-wv-chosen-line bg-wv-chosen font-medium text-wv-fg"
                : "border-wv-control text-wv-secondary",
            )}
          >
            {tab.label}
            {tab.count === undefined ? null : (
              <span
                data-testid={testIds.tabCount(name, tab.id)}
                className="text-wv-muted"
              >
                {tab.count}
              </span>
            )}
          </button>
        );
      })}
    </>
  );
  return sort === undefined ? (
    <div
      className={cn(
        "wv-xscroll flex flex-none items-center gap-2 px-4",
        className,
      )}
    >
      {chips}
    </div>
  ) : (
    <div className={cn("flex flex-none items-center gap-2 pr-4", className)}>
      {/* The chips fade out where they pass under the sort, and the last
          one has room to scroll clear of the fade. */}
      <div className="wv-xscroll -my-1 flex min-w-0 flex-1 items-center gap-2 [mask-image:linear-gradient(to_right,#000_calc(100%-28px),transparent)] py-1 pr-7 pl-4">
        {chips}
      </div>
      {sort}
    </div>
  );
}

/** The sort at the end of a phone's chips: an icon opening a menu of orders, the one in force marked. */
export function PhoneSortChip<Value extends string>({
  open,
  onOpen,
  label,
  menuLabel,
  options,
  selected,
  onSelect,
}: {
  open: boolean;
  onOpen: (open: boolean) => void;
  /** The chip's accessible name: the order in force, in words. */
  label: string;
  menuLabel: string;
  options: readonly { value: Value; label: string }[];
  selected: Value;
  onSelect: (value: Value) => void;
}) {
  return (
    <div className="relative flex-none">
      <button
        type="button"
        data-wv-menu-trigger=""
        aria-haspopup="menu"
        aria-expanded={open}
        aria-label={label}
        onClick={() => onOpen(!open)}
        className={cn(CHIP_IDLE, "w-9 justify-center px-0")}
      >
        <Icon name="priority" size={16} />
      </button>
      <Menu
        open={open}
        onDismiss={() => onOpen(false)}
        label={menuLabel}
        className="top-[42px] right-0 w-[200px]"
      >
        {options.map((option) => (
          <MenuItem
            key={option.value}
            selected={option.value === selected}
            onSelect={() => onSelect(option.value)}
          >
            {option.label}
          </MenuItem>
        ))}
      </Menu>
    </div>
  );
}
