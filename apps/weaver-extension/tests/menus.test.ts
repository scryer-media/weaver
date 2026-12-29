// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  MAX_MENU_CATEGORIES,
  menuEntries,
  menuIdText,
  menuOf,
  parseMenuId,
  plainTitle,
  sameMenu,
} from "../src/menus.ts";

const names = (count: number) =>
  Array.from({ length: count }, (_, at) => `category ${at}`);

test("an entry's id is read back as it was made", () => {
  for (const { id } of menuEntries(menuOf(true, names(50)))) {
    assert.deepEqual(parseMenuId(menuIdText(id)), id);
  }
  for (const text of [
    "",
    "other",
    "category",
    "category:",
    "category:-1",
    "category:01",
    "category:1x",
    `category:${MAX_MENU_CATEGORIES}`,
    7,
  ]) {
    assert.equal(parseMenuId(text), null, String(text));
  }
});

test("the categories are listed in order, up to the bound", () => {
  const listed = (count: number) =>
    menuEntries(menuOf(true, names(count))).flatMap(({ title }) =>
      title.kind === "name" ? [title.name] : [],
    );
  assert.deepEqual(listed(3), names(3));
  assert.deepEqual(listed(100), names(MAX_MENU_CATEGORIES));
  const kinds = (linked: boolean, count: number) =>
    menuEntries(menuOf(linked, names(count))).map(({ id }) => id.kind);
  assert.deepEqual(kinds(true, 0), ["parent", "send", "paused", "gap", "ask"]);
  // The categories are in the menu itself, between two lines.
  assert.deepEqual(kinds(true, 2), [
    "parent",
    "send",
    "paused",
    "gap",
    "category",
    "category",
    "gap",
    "ask",
  ]);
  for (const { id, under } of menuEntries(menuOf(true, names(2)))) {
    if (id.kind === "category") assert.deepEqual(under, { kind: "parent" });
  }
  assert.deepEqual(kinds(false, 3), ["send"]);
});

test("every entry comes after the one it is under", () => {
  const seen = new Set<string>();
  for (const { id, under } of menuEntries(menuOf(true, names(2)))) {
    if (under !== null) assert.ok(seen.has(menuIdText(under)));
    seen.add(menuIdText(id));
  }
});

test("the menu is made again only when it differs", () => {
  const menu = menuOf(true, ["a", "b"]);
  assert.ok(sameMenu(menu, menuOf(true, ["a", "b"])));
  assert.ok(!sameMenu(menu, menuOf(true, ["b", "a"])));
  assert.ok(!sameMenu(menu, menuOf(true, ["a"])));
  assert.ok(!sameMenu(menu, menuOf(false, [])));
  assert.ok(!sameMenu(null, menu));
  // Past the bound nothing of the menu changes.
  assert.ok(sameMenu(menuOf(true, names(40)), menuOf(true, names(41))));
});

test("a category's name is shown as it is", () => {
  assert.equal(plainTitle("Film & TV"), "Film && TV");
  assert.ok(!plainTitle("100%s").includes("%s"));
});
