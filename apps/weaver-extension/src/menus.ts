// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { TextKey } from "./text-keys.ts";

/** The menu on a link: its entries, and which of them was chosen. */

/** The most categories listed. The view that asks has them all. */
export const MAX_MENU_CATEGORIES = 30;

export type MenuId =
  /** Its entries are below it. */
  | { kind: "parent" }
  /** A line between groups of entries: 0 before the categories, 1 after. */
  | { kind: "gap"; at: 0 | 1 }
  | { kind: "send" }
  | { kind: "paused" }
  /** Its place in the list the menu was made of. */
  | { kind: "category"; at: number }
  | { kind: "ask" };

export function menuIdText(id: MenuId): string {
  switch (id.kind) {
    case "parent":
    case "send":
    case "paused":
    case "ask":
      return id.kind;
    case "gap":
      return `gap:${id.at}`;
    case "category":
      return `category:${id.at}`;
  }
}

/** The one reading of an entry's id. */
export function parseMenuId(text: string | number): MenuId | null {
  switch (text) {
    case "parent":
    case "send":
    case "paused":
    case "ask":
      return { kind: text };
    case "gap:0":
      return { kind: "gap", at: 0 };
    case "gap:1":
      return { kind: "gap", at: 1 };
  }
  const [, digits] = /^category:(0|[1-9]\d?)$/.exec(String(text)) ?? [];
  const at = Number(digits);
  return digits !== undefined && at < MAX_MENU_CATEGORIES
    ? { kind: "category", at }
    : null;
}

export type Menu =
  { kind: "notLinked" } | { kind: "linked"; categories: string[] };

export function menuOf(linked: boolean, categories: readonly string[]): Menu {
  return linked
    ? { kind: "linked", categories: categories.slice(0, MAX_MENU_CATEGORIES) }
    : { kind: "notLinked" };
}

export function sameMenu(one: Menu | null, other: Menu): boolean {
  if (one === null || one.kind !== other.kind) return false;
  if (one.kind === "notLinked" || other.kind === "notLinked") return true;
  return (
    one.categories.length === other.categories.length &&
    one.categories.every((name, at) => name === other.categories[at])
  );
}

export type MenuTitle =
  | { kind: "text"; key: TextKey }
  | { kind: "name"; name: string }
  /** A line, which has no words. */
  | { kind: "line" };

export interface MenuEntry {
  id: MenuId;
  under: MenuId | null;
  title: MenuTitle;
}

/** Each entry comes after the one it is under. */
export function menuEntries(menu: Menu): MenuEntry[] {
  const words = (key: TextKey): MenuTitle => ({ kind: "text", key });
  switch (menu.kind) {
    case "notLinked":
      return [
        { id: { kind: "send" }, under: null, title: words("sendToWeaver") },
      ];
    case "linked": {
      const parent: MenuId = { kind: "parent" };
      const line = (at: 0 | 1): MenuEntry => ({
        id: { kind: "gap", at },
        under: parent,
        title: { kind: "line" },
      });
      // Each sends at once in that category: the menu is where it is chosen.
      const categories: MenuEntry[] =
        menu.categories.length === 0
          ? [line(1)]
          : [
              line(0),
              ...menu.categories.map((name, at): MenuEntry => ({
                id: { kind: "category", at },
                under: parent,
                title: { kind: "name", name },
              })),
              line(1),
            ];
      return [
        { id: parent, under: null, title: words("sendToWeaver") },
        { id: { kind: "send" }, under: parent, title: words("send") },
        { id: { kind: "paused" }, under: parent, title: words("sendPaused") },
        ...categories,
        { id: { kind: "ask" }, under: parent, title: words("ask") },
      ];
    }
  }
}

/** A name as a menu shows it: `&` marks a key there, and `%s` a selection. */
export function plainTitle(name: string): string {
  return name.replaceAll("&", "&&").replaceAll("%s", "%\u200bs");
}
