// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";

import {
  copyPendingText,
  joinMagnetLinks,
} from "../src/next/data/magnet-links.ts";

const ONE = "magnet:?xt=urn:btih:" + "a".repeat(40) + "&dn=one";
const TWO = "magnet:?xt=urn:btih:" + "b".repeat(40) + "&dn=two";

test("a selection's links go one per line, and its usenet jobs are skipped", () => {
  const joined = joinMagnetLinks({
    queueItems: [
      { torrent: { magnetLink: ONE } },
      { torrent: null },
      null,
      { torrent: { magnetLink: TWO } },
    ],
  });
  assert.deepEqual(joined, { text: `${ONE}\n${TWO}`, count: 2 });
});

test("a selection of usenet jobs alone has no link", () => {
  assert.deepEqual(joinMagnetLinks({ queueItems: [{ torrent: null }] }), {
    text: "",
    count: 0,
  });
  assert.deepEqual(joinMagnetLinks({}), { text: "", count: 0 });
});

type Globals = { navigator?: unknown; ClipboardItem?: unknown };

async function withGlobals(
  values: Globals,
  run: () => Promise<void>,
): Promise<void> {
  const saved = Object.getOwnPropertyDescriptors(globalThis);
  for (const [name, value] of Object.entries(values)) {
    Object.defineProperty(globalThis, name, {
      value,
      configurable: true,
      writable: true,
    });
  }
  try {
    await run();
  } finally {
    for (const name of Object.keys(values)) {
      const original = saved[name];
      if (original) {
        Object.defineProperty(globalThis, name, original);
      } else {
        delete (globalThis as Record<string, unknown>)[name];
      }
    }
  }
}

class FakeItem {
  readonly parts: Record<string, Promise<Blob>>;
  constructor(parts: Record<string, Promise<Blob>>) {
    this.parts = parts;
  }
}

test("where a ClipboardItem takes a promise, the write starts before the text is read", async () => {
  const written: string[] = [];
  let release: (text: string) => void = () => undefined;
  const pending = new Promise<string>((resolve) => (release = resolve));
  let writes = 0;
  const clipboard = {
    write: async (items: FakeItem[]) => {
      writes++;
      written.push(await (await items[0]!.parts["text/plain"]!).text());
    },
  };
  await withGlobals(
    { navigator: { clipboard }, ClipboardItem: FakeItem },
    () => {
      const copied = copyPendingText(pending, async () => {
        throw new Error("the fallback is not used");
      });
      assert.equal(writes, 1);
      release(`${ONE}\n${TWO}`);
      return copied.then((outcome) => assert.equal(outcome, true));
    },
  );
  assert.deepEqual(written, [`${ONE}\n${TWO}`]);
});

test("without a ClipboardItem the text is copied once it is read", async () => {
  const taken: string[] = [];
  await withGlobals({ navigator: {}, ClipboardItem: undefined }, async () => {
    const copied = await copyPendingText(Promise.resolve(ONE), async (text) => {
      taken.push(text);
      return true;
    });
    assert.equal(copied, true);
  });
  assert.deepEqual(taken, [ONE]);
});

test("nothing to copy, or a failed read, copies nothing", async () => {
  await withGlobals({ navigator: {}, ClipboardItem: undefined }, async () => {
    const never = async () => {
      throw new Error("the fallback is not used");
    };
    assert.equal(await copyPendingText(Promise.resolve(""), never), false);
    assert.equal(
      await copyPendingText(Promise.reject(new Error("offline")), never),
      false,
    );
  });
});
