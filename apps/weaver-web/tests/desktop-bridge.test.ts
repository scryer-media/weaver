// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import type { OpenItem } from "../src/lib/android-bridge.ts";
import {
  connectDesktopBridge,
  desktopHostOf,
  type DesktopHostObject,
} from "../src/lib/desktop-bridge.ts";

function fakeHost(platform: "macos" | "windows" = "macos") {
  const sent: unknown[] = [];
  const listeners: ((event: { data: unknown }) => void)[] = [];
  const host: DesktopHostObject = {
    platform,
    postMessage(message) {
      sent.push(JSON.parse(message));
    },
    addEventListener(_type, listener) {
      listeners.push(listener);
    },
  };
  const deliver = (data: unknown) => {
    for (const listener of listeners) listener({ data });
  };
  return { host, sent, deliver };
}

test("only the desktop app's object is taken as the app", () => {
  const { host } = fakeHost("windows");
  assert.equal(desktopHostOf(host), host);
  assert.equal(desktopHostOf(undefined), null);
  assert.equal(desktopHostOf({ ...host, platform: "linux" }), null);
  assert.equal(desktopHostOf({ ...host, postMessage: "no" }), null);
  assert.equal(desktopHostOf({ platform: "macos", postMessage() {} }), null);
});

test("an open message from the app queues its files and links", () => {
  const { host, deliver } = fakeHost();
  const queued: OpenItem[][] = [];
  connectDesktopBridge(host, (items) => queued.push(items));
  deliver(
    JSON.stringify({
      type: "open",
      items: [
        {
          kind: "file",
          name: "Show.torrent",
          base64: Buffer.from("d4:infoe").toString("base64"),
        },
        { kind: "link", uri: "magnet:?xt=urn:btih:abc" },
      ],
    }),
  );
  assert.equal(queued.length, 1);
  assert.equal(queued[0]!.length, 2);
  assert.deepEqual(queued[0]![1], {
    kind: "link",
    uri: "magnet:?xt=urn:btih:abc",
  });
  const file = queued[0]![0] as Extract<OpenItem, { kind: "file" }>;
  assert.equal(file.name, "Show.torrent");
  assert.equal(new TextDecoder().decode(file.bytes), "d4:infoe");
});

test("anything but an open message is dropped", () => {
  const { host, deliver } = fakeHost();
  const queued: OpenItem[][] = [];
  connectDesktopBridge(host, (items) => queued.push(items));
  deliver({ type: "open", items: [] });
  deliver("not json");
  deliver(JSON.stringify({ type: "ready" }));
  deliver(
    JSON.stringify({
      type: "open",
      items: [{ kind: "link", uri: "file:///etc/passwd" }],
    }),
  );
  assert.deepEqual(queued, []);
});

test("the page says it is ready once, and asks for the default app", () => {
  const { host, sent } = fakeHost();
  const bridge = connectDesktopBridge(host, () => {});
  assert.equal(bridge.platform, "macos");
  bridge.announceReady();
  bridge.announceReady();
  bridge.makeDefault(false);
  bridge.makeDefault(true);
  assert.deepEqual(sent, [
    { type: "ready" },
    { type: "makeDefault", torrents: false },
    { type: "makeDefault", torrents: true },
  ]);
});
