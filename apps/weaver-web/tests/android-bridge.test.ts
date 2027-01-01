// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  APPEARANCE_TOKENS,
  OPEN_MAX_BYTES,
  PENDING_MAX_BYTES,
  PENDING_MAX_ITEMS,
  androidFormOf,
  androidOpenPending,
  androidOpenRefused,
  appearanceMessage,
  parseLanAddress,
  parseOpenMessage,
  queueOpenItems,
  sanitizeFileName,
  takeAndroidOpen,
} from "../src/lib/android-bridge.ts";

const WEBVIEW =
  "Mozilla/5.0 (Linux; Android 14; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/151.0.0.0 Mobile Safari/537.36";
const base64 = (text: string) => Buffer.from(text).toString("base64");

test("the app is known by the suffix it adds to the user agent, and only by that", () => {
  assert.equal(androidFormOf(`${WEBVIEW} WeaverAndroid/1 (phone)`), "phone");
  assert.equal(androidFormOf(`${WEBVIEW} WeaverAndroid/1 (tv)`), "tv");
  assert.equal(androidFormOf(WEBVIEW), null);
  // Anywhere but the end, another version, or another form is not the app.
  assert.equal(androidFormOf(`${WEBVIEW} WeaverAndroid/1 (tv) Extra`), null);
  assert.equal(androidFormOf(`${WEBVIEW} WeaverAndroid/2 (tv)`), null);
  assert.equal(androidFormOf(`${WEBVIEW} WeaverAndroid/1 (watch)`), null);
  assert.equal(androidFormOf(`${WEBVIEW}WeaverAndroid/1 (tv)`), null);
});

test("a handed-over file keeps only a printable name, without folders", () => {
  assert.equal(sanitizeFileName("Show.S01E01.nzb"), "Show.S01E01.nzb");
  assert.equal(sanitizeFileName("../../etc/Show.nzb"), "Show.nzb");
  assert.equal(sanitizeFileName("C:\\Downloads\\Show.nzb"), "Show.nzb");
  assert.equal(sanitizeFileName("Sh\u0000ow\u001f.nzb\u007f"), "Show.nzb");
  assert.equal(sanitizeFileName("x".repeat(300)), "x".repeat(255));
  for (const name of ["", "..", ".", "folder/", " \u0001 "])
    assert.equal(sanitizeFileName(name), null, JSON.stringify(name));
});

test("an open message gives its links and files", () => {
  const items = parseOpenMessage(
    JSON.stringify({
      type: "open",
      items: [
        { kind: "link", uri: " magnet:?xt=urn:btih:abc " },
        { kind: "link", uri: "https://files.invalid/get/1.nzb" },
        { kind: "file", name: "a/Show.nzb", base64: base64("<nzb/>") },
      ],
    }),
  );
  assert.ok(items);
  assert.deepEqual(items.slice(0, 2), [
    { kind: "link", uri: "magnet:?xt=urn:btih:abc" },
    { kind: "link", uri: "https://files.invalid/get/1.nzb" },
  ]);
  const file = items[2]!;
  assert.equal(file.kind, "file");
  if (file.kind !== "file") return;
  assert.equal(file.name, "Show.nzb");
  assert.equal(new TextDecoder().decode(file.bytes), "<nzb/>");
});

test("a message with anything wrong in it is refused whole", () => {
  const good = { kind: "link", uri: "magnet:?xt=urn:btih:abc" };
  const refused: unknown[] = [
    undefined,
    42,
    "not json",
    JSON.stringify(null),
    JSON.stringify({ type: "appearance", items: [good] }),
    JSON.stringify({ type: "open" }),
    JSON.stringify({ type: "open", items: [] }),
    JSON.stringify({
      type: "open",
      items: Array.from({ length: 65 }, () => good),
    }),
    JSON.stringify({ type: "open", items: [good, { kind: "link", uri: "" }] }),
    JSON.stringify({
      type: "open",
      items: [good, { kind: "link", uri: "javascript:alert(1)" }],
    }),
    JSON.stringify({
      type: "open",
      items: [good, { kind: "link", uri: "file:///etc/passwd" }],
    }),
    JSON.stringify({
      type: "open",
      items: [{ kind: "link", uri: "https://a.invalid/x y" }],
    }),
    JSON.stringify({
      type: "open",
      items: [{ kind: "link", uri: `magnet:?${"x".repeat(16 * 1024)}` }],
    }),
    JSON.stringify({ type: "open", items: [{ kind: "folder", path: "/" }] }),
    JSON.stringify({
      type: "open",
      items: [{ kind: "file", name: "..", base64: base64("x") }],
    }),
    JSON.stringify({
      type: "open",
      items: [{ kind: "file", name: "a.nzb", base64: "not base64!" }],
    }),
    JSON.stringify({
      type: "open",
      items: [{ kind: "file", name: "a.nzb", base64: "abc" }],
    }),
    JSON.stringify({ type: "open", items: [{ kind: "file", name: "a.nzb" }] }),
  ];
  for (const raw of refused)
    assert.equal(parseOpenMessage(raw), null, String(raw).slice(0, 80));
});

test("files that together pass the size bound are refused", () => {
  // Two files that each fit but together pass the bound.
  const half = "A".repeat(((OPEN_MAX_BYTES / 2 + 3) / 3) * 4 + 4);
  assert.equal(
    parseOpenMessage(
      JSON.stringify({
        type: "open",
        items: [
          { kind: "file", name: "a.nzb", base64: half },
          { kind: "file", name: "b.nzb", base64: half },
        ],
      }),
    ),
    null,
  );
});

test("what waits for the Add dialog is bounded in count and bytes, and taking it makes room", () => {
  const file = (bytes: Uint8Array) =>
    ({ kind: "file", name: "a.nzb", bytes }) as const;
  // One buffer shared by every item: the bound is on what the items hold.
  const full = new Uint8Array(OPEN_MAX_BYTES);
  for (let held = 0; held < PENDING_MAX_BYTES; held += OPEN_MAX_BYTES)
    queueOpenItems([file(full)]);
  const waiting = androidOpenPending();
  assert.equal(waiting, PENDING_MAX_BYTES / OPEN_MAX_BYTES);
  assert.equal(androidOpenRefused(), 0);

  queueOpenItems([file(new Uint8Array(1))]);
  assert.equal(androidOpenPending(), waiting);
  assert.equal(androidOpenRefused(), 1);

  assert.equal(takeAndroidOpen().files.length, waiting);
  const small = file(new Uint8Array(1));
  queueOpenItems(Array.from({ length: PENDING_MAX_ITEMS }, () => small));
  assert.equal(androidOpenPending(), PENDING_MAX_ITEMS);
  // A link counts as a file does.
  queueOpenItems([{ kind: "link", uri: "magnet:?xt=urn:btih:a" }]);
  assert.equal(androidOpenPending(), PENDING_MAX_ITEMS);
  assert.equal(androidOpenRefused(), 2);
  takeAndroidOpen();
  assert.equal(androidOpenPending(), 0);
});

test("the appearance message carries every token as #rrggbb and the scheme", () => {
  const drawn: Record<string, string> = {};
  for (const [index, token] of Object.values(APPEARANCE_TOKENS).entries())
    drawn[`var(${token})`] = `#0000${index.toString(16).padStart(2, "0")}`;
  const message = appearanceMessage((expression) => drawn[expression] ?? null);
  assert.ok(message);
  assert.equal(message.type, "appearance");
  assert.equal(message.dark, true);
  assert.deepEqual(Object.keys(message.colors), Object.keys(APPEARANCE_TOKENS));
  assert.equal(message.colors.app, "#000000");
  assert.equal(message.colors.error, "#00000d");

  const light = appearanceMessage((expression) =>
    expression === "var(--color-wv-app)" ? "#f0f0f0" : "#123456",
  );
  assert.equal(light?.dark, false);

  // A colour that does not resolve sends nothing rather than a wrong colour.
  assert.equal(
    appearanceMessage((expression) =>
      expression === "var(--color-wv-accent)" ? null : "#123456",
    ),
    null,
  );
  assert.equal(
    appearanceMessage((expression) =>
      expression === "var(--color-wv-accent)" ? "rgb(1, 2, 3)" : "#123456",
    ),
    null,
  );
});

test("the device's address is an IPv4 address or none", () => {
  const answer = (address: unknown) =>
    parseLanAddress(JSON.stringify({ type: "lanAddress", id: 4, address }));
  assert.deepEqual(answer("192.168.1.42"), { id: 4, address: "192.168.1.42" });
  for (const other of [null, "", "192.168.1", "192.168.1.256", "evil.test", 7])
    assert.deepEqual(answer(other), { id: 4, address: null });
  assert.equal(parseLanAddress('{"type":"saved","id":4}'), null);
  assert.equal(parseLanAddress('{"type":"lanAddress"}'), null);
  assert.equal(parseLanAddress("not json"), null);
});
