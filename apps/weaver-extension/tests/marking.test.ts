// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { isDeepStrictEqual } from "node:util";
import { isPageOf } from "../src/address.ts";
import { MARK_FILE, MARK_ID, Marking } from "../src/marking.ts";
import type { Link } from "../src/store.ts";
import { area, browser, LINK, memory, pages, type Heard } from "./memory.ts";

const OWN = "chrome-extension://own/";
const SITE = "http://weaver.test/*";
const OTHER: Link = { ...LINK, base: "https://other.test/weaver" };
const OTHER_SITE = "https://other.test/*";

const OPEN = {
  1: "http://weaver.test:9090/settings",
  2: "https://weaver.test/",
  3: "http://files.i2p/",
  4: "https://other.test/weaver/",
  // Another Weaver on the first one's host.
  5: "http://weaver.test:7070/settings",
  // Beside the other one's base path.
  6: "https://other.test/weavers",
  7: "https://other.test/",
};
const version = () => "1.2.3";

test("a page is the Weaver's by its scheme, host, port and path", () => {
  for (const [base, address, held] of [
    [LINK.base, "http://weaver.test:9090/", true],
    [LINK.base, "http://weaver.test:9090/settings?a#b", true],
    [LINK.base, "http://weaver.test:7070/", false],
    [LINK.base, "http://weaver.test/", false],
    [LINK.base, "https://weaver.test:9090/", false],
    [LINK.base, "http://evil.test:9090/http://weaver.test:9090/", false],
    [OTHER.base, "https://other.test/weaver", true],
    [OTHER.base, "https://other.test:443/weaver/queue", true],
    [OTHER.base, "https://other.test/weavers", false],
    [OTHER.base, "https://other.test/", false],
    [OTHER.base, "about:blank", false],
    [OTHER.base, "", false],
  ] as const) {
    assert.equal(isPageOf(base, address), held, `${base} ${address}`);
  }
});

test("only a page of the linked Weaver is told so", async () => {
  const { local } = memory();
  const { scripting, tabs } = pages();
  const marking = new Marking({ local, scripting, tabs, version });
  const own = OPEN[1];
  assert.deepEqual(await marking.answer(own), { kind: "notLinked" });
  await local.set({ link: LINK });
  assert.deepEqual(await marking.answer(own), {
    kind: "linked",
    version: "1.2.3",
  });
  assert.deepEqual(await marking.answer(OPEN[5]), { kind: "notLinked" });
  assert.deepEqual(await marking.answer(null), { kind: "notLinked" });

  local.get = () => Promise.reject(new Error("the disk failed"));
  assert.deepEqual(await marking.answer(own), { kind: "notLinked" });
});

test("a start brings the script in line with the link, once", async () => {
  const { local } = memory();
  const { scripting, tabs, asked, ran, marked, script } = pages(OPEN);
  const started = () =>
    new Marking({ local, scripting, tabs, version }).reconcile();

  await started();
  assert.deepEqual(asked, [], "not linked, and nothing registered");

  await local.set({ link: LINK });
  await started();
  await started();
  assert.deepEqual(asked, ["register"]);
  assert.deepEqual(script(), {
    id: MARK_ID,
    matches: [SITE],
    js: [MARK_FILE],
    runAt: "document_start",
    allFrames: false,
    persistAcrossSessions: true,
  });

  // Linked elsewhere, and then unlinked, with the background not there.
  await local.set({ link: OTHER });
  await started();
  assert.deepEqual(marked(), [OTHER_SITE]);
  await local.remove("link");
  await started();
  await started();
  assert.equal(marked(), null);
  assert.deepEqual(asked, ["register", "unregister", "register", "unregister"]);
  // The marks of a Weaver no longer linked go, and a start adds none.
  assert.deepEqual(ran, [
    { tabId: 1, what: "unmark" },
    { tabId: 5, what: "unmark" },
    { tabId: 4, what: "unmark" },
    { tabId: 6, what: "unmark" },
    { tabId: 7, what: "unmark" },
  ]);
});

test("a new token leaves the script as it is", async () => {
  const { local } = memory();
  const { scripting, tabs, asked, ran } = pages(OPEN);
  await local.set({ link: LINK });
  await new Marking({ local, scripting, tabs, version }).linkTurned(
    "same",
    LINK.base,
  );
  assert.deepEqual(asked, []);
  assert.deepEqual(ran, []);
});

test("a page that cannot be marked holds nothing up", async () => {
  const { local } = memory();
  const held = pages(OPEN);
  const marking = new Marking({
    local,
    tabs: held.tabs,
    version,
    scripting: {
      ...held.scripting,
      executeScript: () => Promise.reject(new Error("the tab is gone")),
    },
  });
  await local.set({ link: LINK });
  await marking.linkTurned("made", null);
  assert.deepEqual(held.marked(), [SITE]);
  await local.remove("link");
  await marking.linkTurned("ended", LINK.base);
  assert.equal(held.marked(), null);
});

/** Ends once `held` is so. */
async function until(held: () => boolean): Promise<void> {
  while (!held()) await new Promise((next) => setImmediate(next));
}

test("the background marks the Weaver it is linked to, while it is", async () => {
  type Changed = Parameters<NonNullable<Parameters<typeof area>[0]>>[0];
  const hearing: ((changes: Changed) => void)[] = [];
  const disk = area((changes) => {
    for (const hears of hearing) hears(changes);
  });
  const { scripting, tabs, sendMessage, listen, settled, marks, marked } =
    pages(OPEN);
  let answers: () => Response = () => {
    throw new TypeError("nothing is there");
  };
  let heard: Heard | null = null;
  Object.assign(globalThis, {
    __TARGET__: "chrome",
    fetch: async () => answers(),
    chrome: browser({
      scripting,
      tabs: { ...tabs, sendMessage: async () => undefined },
      notifications: browser({ getAll: async () => ({}) }),
      storage: {
        local: {
          ...disk,
          onChanged: {
            addListener: (hears: (changes: Changed) => void) =>
              void hearing.push(hears),
          },
        },
        session: { ...area(), onChanged: { addListener: () => {} } },
      },
      runtime: browser({
        getURL: (path: string) => OWN + path,
        getManifest: () => ({ version: version() }),
        sendMessage,
        onMessage: { addListener: (hears: Heard) => (heard = hears) },
      }),
    }),
  });
  await import("../src/background.ts");
  const hears = heard as Heard | null;
  assert.ok(hears);
  listen(hears);
  const ask = (name: string) =>
    new Promise<unknown>((answered) => {
      hears({ name, ask: null }, { url: `${OWN}popup.html` }, answered);
    });

  /** The marks are these, and every script begun has ended. */
  const ends = async (wanted: Record<number, string>) => {
    await until(() => isDeepStrictEqual(marks(), wanted));
    await settled();
    assert.deepEqual(marks(), wanted);
  };

  // Not the other Weaver on its host.
  await disk.set({ link: LINK });
  await ends({ 1: "1.2.3" });
  assert.deepEqual(marked(), [SITE]);

  // Moved to that one: the same site to the browser, so registered as it was.
  await disk.set({ link: { ...LINK, base: "http://weaver.test:7070" } });
  await ends({ 5: "1.2.3" });
  assert.deepEqual(marked(), [SITE]);

  // Moved to another host, under a base path.
  await disk.set({ link: OTHER });
  await ends({ 4: "1.2.3" });
  assert.deepEqual(marked(), [OTHER_SITE]);

  // Weaver ends the link: the token is spent.
  answers = () =>
    new Response(JSON.stringify({ error: "invalid_grant" }), { status: 400 });
  await ask("queue");
  await ends({});
  await until(() => marked() === null);
  assert.deepEqual(await disk.get("linkEnded"), { linkEnded: true });

  answers = () => {
    throw new TypeError("nothing is there");
  };
  await disk.set({ link: LINK });
  await ends({ 1: "1.2.3" });
  assert.deepEqual(marked(), [SITE]);

  await ask("unlink");
  await ends({});
  await until(() => marked() === null);
  assert.deepEqual(await disk.get("link"), {});
});
