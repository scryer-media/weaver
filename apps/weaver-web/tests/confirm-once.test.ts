// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  CONFIRM_ONCE,
  confirmOnceDismissed,
  dismissConfirmOnce,
} from "../src/next/data/confirm-once.ts";

const KEY = "weaver.ui.confirm-once";

function memoryStorage(initial: Record<string, string> = {}) {
  const items = new Map(Object.entries(initial));
  const storage = {
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => {
      items.set(key, value);
    },
  } as unknown as Storage;
  return { items, storage: () => storage };
}

const blocked = (): Storage => {
  throw new Error("storage is blocked");
};

test("a confirmation asks until it is dismissed for good", () => {
  const { items, storage } = memoryStorage();
  assert.equal(confirmOnceDismissed(CONFIRM_ONCE.superSeeding, storage), false);

  dismissConfirmOnce(CONFIRM_ONCE.superSeeding, storage);

  assert.equal(confirmOnceDismissed(CONFIRM_ONCE.superSeeding, storage), true);
  assert.deepEqual(JSON.parse(items.get(KEY) ?? ""), ["torrent.super-seeding"]);
});

test("dismissing twice keeps one entry and the others that were there", () => {
  const { items, storage } = memoryStorage({ [KEY]: '["another.dialog"]' });

  dismissConfirmOnce(CONFIRM_ONCE.superSeeding, storage);
  dismissConfirmOnce(CONFIRM_ONCE.superSeeding, storage);

  assert.deepEqual(JSON.parse(items.get(KEY) ?? ""), [
    "another.dialog",
    "torrent.super-seeding",
  ]);
});

test("unreadable or blocked storage asks, and dismissing does not throw", () => {
  for (const stored of ["not json", '{"a":1}', "[1,null]"]) {
    const { storage } = memoryStorage({ [KEY]: stored });
    assert.equal(
      confirmOnceDismissed(CONFIRM_ONCE.superSeeding, storage),
      false,
    );
  }
  assert.equal(confirmOnceDismissed(CONFIRM_ONCE.superSeeding, blocked), false);
  dismissConfirmOnce(CONFIRM_ONCE.superSeeding, blocked);
});
