// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import {
  catchingInEffect,
  catchingState,
  catchingWanted,
  decideClick,
  decideDownload,
  type Download,
  type Click,
} from "../src/catching.ts";

const CLICK: Click = {
  trusted: true,
  button: 0,
  ctrl: false,
  meta: false,
  shift: false,
  alt: false,
  href: "http://files.i2p/a.torrent",
};
const ignored = (change: Partial<Click>, inEffect = true) => {
  const decision = decideClick({ ...CLICK, ...change }, inEffect);
  return decision.kind === "ignore" ? decision.reason : null;
};

test("a plain click on what the address names goes to Weaver", () => {
  for (const href of [
    "http://files.i2p/a.torrent",
    "http://files.i2p/a.torrent?key=1",
    "http://files.i2p/a.torrent#top",
    "http://files.i2p/A.TORRENT",
    "http://files.i2p/a.nzb",
    "http://files.i2p/A.NZB.GZ?key=1",
    "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
  ]) {
    assert.deepEqual(decideClick({ ...CLICK, href }, true), {
      kind: "act",
      url: href,
    });
  }
});

test("every other click is the browser's", () => {
  assert.equal(ignored({}, false), "notInEffect");
  assert.equal(ignored({ trusted: false }), "untrusted");
  assert.equal(ignored({ button: 1 }), "otherButton");
  assert.equal(ignored({ button: 2 }), "otherButton");
  for (const key of ["ctrl", "meta", "shift", "alt"] as const) {
    assert.equal(ignored({ [key]: true }), "modifier", key);
  }
  assert.equal(ignored({ href: null }), "noLink");
  for (const href of [
    "",
    "http://files.i2p/download?next=a.torrent.html",
    "http://files.i2p/download/17",
    "http://files.i2p/a.torrent/",
    "http://files.i2p/a.torrent.html",
    "javascript:void('a.torrent')",
    "file:///a.torrent",
  ]) {
    assert.equal(ignored({ href }), "notNamedByAddress", href);
  }
});

test("clicks are caught with a link, unless switched off", () => {
  assert.equal(catchingWanted(null), true);
  assert.equal(catchingWanted(true), true);
  assert.equal(catchingWanted(false), false);
  assert.equal(catchingInEffect(true, null), true);
  assert.equal(catchingInEffect(true, true), true);
  assert.equal(catchingInEffect(true, false), false);
  assert.equal(catchingInEffect(false, null), false);
  assert.equal(catchingInEffect(false, true), false);
});

const OFF_UNLINKED = { kind: "off", why: "notLinked" } as const;
const OFF_SWITCHED = { kind: "off", why: "switchedOff" } as const;

test("the state of catching says why it is off", () => {
  for (const [linked, held, state] of [
    [true, null, { kind: "on" }],
    [true, true, { kind: "on" }],
    [true, false, OFF_SWITCHED],
    [false, null, OFF_UNLINKED],
    [false, true, OFF_UNLINKED],
    [false, false, OFF_UNLINKED],
  ] as const) {
    assert.deepEqual(catchingState(linked, held), state);
    assert.equal(catchingInEffect(linked, held), state.kind === "on");
  }
});

test("each state of catching has its words", async () => {
  const words: Record<string, { message: string }> = JSON.parse(
    readFileSync(
      join(import.meta.dirname, "..", "_locales", "en", "messages.json"),
      "utf8",
    ),
  );
  // What the texts need of a browser.
  Object.assign(globalThis, {
    __TARGET__: "chrome",
    chrome: {
      storage: { local: {}, session: {} },
      i18n: { getMessage: (key: string) => words[key]?.message ?? "" },
    },
  });
  const { catchingText } = await import("../src/texts.ts");
  assert.equal(catchingText({ kind: "on" }), "On");
  assert.equal(catchingText(OFF_UNLINKED), "Off · Not linked");
  assert.equal(catchingText(OFF_SWITCHED), "Off · Switched off");
});

test("a download from an I2P site that is a torrent or NZB goes to Weaver", () => {
  const at = "http://files.i2p/index.php?action=Download&id=7";
  const of = (download: Partial<Download>, inEffect = true) =>
    decideDownload(
      { url: at, mime: null, filename: null, ...download },
      inEffect,
    );
  assert.deepEqual(of({ mime: "application/x-bittorrent" }), {
    kind: "act",
    url: at,
    name: "",
  });
  assert.deepEqual(
    of({ mime: "Application/X-BitTorrent; charset=binary", filename: "a b" }),
    { kind: "act", url: at, name: "a b" },
  );
  assert.deepEqual(
    of({ mime: "application/octet-stream", filename: "/tmp/dl/A.Torrent" }),
    { kind: "act", url: at, name: "A.Torrent" },
  );
  assert.equal(of({ filename: "C:\\dl\\a.nzb.gz" }).kind, "act");
  const ignored = (download: Partial<Download>, inEffect = true) => {
    const decision = of(download, inEffect);
    return decision.kind === "ignore" ? decision.reason : null;
  };
  assert.equal(
    ignored({ mime: "application/x-bittorrent" }, false),
    "notInEffect",
  );
  assert.equal(
    ignored({ mime: "text/html", filename: "a.html" }),
    "notADownloadKind",
  );
  assert.equal(ignored({}), "notADownloadKind");
  for (const url of [
    "https://site.test/a.torrent",
    "http://i2p/a.torrent",
    "blob:http://files.i2p/1",
    "not an address",
  ]) {
    assert.equal(
      ignored({ url, mime: "application/x-bittorrent" }),
      "notI2p",
      url,
    );
  }
});
