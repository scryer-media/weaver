// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { Store, type Area, type LocalItems } from "../src/store.ts";
import { area, LINK } from "./memory.ts";

/** A disk that says what was asked of it, in order. */
function told(setAccessLevel: Area["setAccessLevel"]) {
  const asked: string[] = [];
  const disk = area();
  const store = new Store<LocalItems>({
    setAccessLevel:
      setAccessLevel &&
      (async (access) => {
        asked.push(access.accessLevel);
        await setAccessLevel(access);
        asked.push("answered");
      }),
    get: (key) => (asked.push("get"), disk.get(key)),
    set: (items) => (asked.push("set"), disk.set(items)),
    remove: (keys) => (asked.push("remove"), disk.remove(keys)),
  });
  return { asked, disk, store };
}

test("the storage is closed to sites before it is read or written", async () => {
  const uses: ((store: Store<LocalItems>) => Promise<unknown>)[] = [
    (store) => store.get("link"),
    (store) => store.set({ link: LINK }),
    (store) => store.remove("link"),
  ];
  for (const use of uses) {
    const { asked, store } = told(async () => {});
    await Promise.all([use(store), use(store)]);
    assert.deepEqual(asked.slice(0, 2), ["TRUSTED_CONTEXTS", "answered"]);
    // Asked once, whoever comes first.
    assert.equal(asked.filter((said) => said === "answered").length, 1);
    assert.equal(asked.length, 4);
  }
});

test("a link is kept where the storage cannot be closed to sites", async () => {
  const refusing = async () => {
    throw new Error("not here");
  };
  for (const level of [undefined, refusing]) {
    const { disk, store } = told(level);
    await store.set({ link: LINK, linkEnded: false });
    assert.deepEqual(await store.get("link"), LINK);
    assert.equal(disk.writes.length, 1);
    await store.remove("link");
    assert.equal(await store.get("link"), null);
  }
});
