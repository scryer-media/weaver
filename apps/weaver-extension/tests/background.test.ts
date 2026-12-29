// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import type { CallName } from "../src/messages.ts";
import { area, LINK } from "./memory.ts";

const OWN = "chrome-extension://own/";

/** Every call the pages make. */
const CALLS: Record<CallName, true> = {
  opened: true,
  refresh: true,
  unlink: true,
  newPassword: true,
  queue: true,
  setLimit: true,
  setPaused: true,
  categories: true,
  hold: true,
  release: true,
  sendAsked: true,
  dropAsked: true,
};

type Heard = (
  message: { name: string; ask: unknown },
  sender: { url?: string; tab?: { id: number }; frameId?: number },
  respond: (answer: unknown) => void,
) => boolean;

/** A browser that answers nothing of note, except where `known` says. */
function browser(known: Record<string, unknown>): unknown {
  return new Proxy(() => {}, {
    get: (_, name) => {
      // Not a promise: awaiting it ends here.
      if (name === "then" || typeof name === "symbol") return undefined;
      return known[name] ?? browser({});
    },
    apply: () => Promise.resolve(undefined),
  });
}

test("a script in a site is told nothing of the link", async () => {
  const disk = area();
  await disk.set({ link: LINK });
  const asked: string[] = [];
  let heard: Heard | null = null;
  const event = { addListener: () => {} };
  Object.assign(globalThis, {
    __TARGET__: "chrome",
    fetch: async () => {
      throw new TypeError("nothing is there");
    },
    chrome: browser({
      storage: {
        local: {
          onChanged: event,
          setAccessLevel: async () => void asked.push("level"),
          get: (key: string) => (asked.push("get"), disk.get(key)),
          set: (items: Record<string, unknown>) => (
            asked.push("set"),
            disk.set(items)
          ),
          remove: (keys: string[]) => (asked.push("remove"), disk.remove(keys)),
        },
        session: { ...area(), onChanged: event },
      },
      runtime: browser({
        getURL: (path: string) => OWN + path,
        onMessage: { addListener: (hears: Heard) => (heard = hears) },
      }),
    }),
  });
  await import("../src/background.ts");
  const hears = heard as Heard | null;
  assert.ok(hears);

  const ask = (url: string | undefined, name: string) =>
    new Promise<unknown>((answered) => {
      const sender = { url, tab: { id: 1 }, frameId: 0 };
      if (!hears({ name, ask: null }, sender, answered)) answered("unheard");
    });
  for (const url of ["http://files.i2p/", `http://files.i2p/${OWN}`, undefined]) {
    for (const name of [...Object.keys(CALLS), "link", "get", "toString"]) {
      assert.equal(await ask(url, name), "unheard", name);
    }
    // All that such a script can ask.
    assert.equal(await ask(url, "catching"), true);
    assert.equal(await ask(url, "caught"), null);
  }

  assert.equal(asked[0], "level");
  assert.equal(asked.filter((said) => said === "level").length, 1);
  assert.ok(asked.includes("get"));
});
