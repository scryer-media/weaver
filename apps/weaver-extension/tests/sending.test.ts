// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  ASKING,
  canAddPaused,
  CATEGORIES_FRESH_MS,
  freshCategories,
  nextAsk,
  type AskEvent,
} from "../src/ask.ts";
import {
  classifyContent,
  classifyLink,
  dispositionName,
  fromBase64,
  linkName,
  MAX_DISPOSITION,
  MAX_PAGE_LINKS,
  pageLinks,
  parseTyped,
  toBase64,
} from "../src/links.ts";
import {
  DEFAULT_OPTIONS,
  readBounded,
  sendItem,
  SendQueue,
  type FetchedFile,
  type Page,
  type SendParts,
} from "../src/send.ts";

const bytes = (text: string) => new TextEncoder().encode(text);
const TORRENT = bytes("d8:announce3:abce");
const NZB = bytes('<?xml version="1.0"?>\n<nzb xmlns="x">');
const HTML = bytes("<!doctype html><title>Sign in</title>");
const GZIP = Uint8Array.of(0x1f, 0x8b, 8, 0);

test("a link's kind, from its address", () => {
  for (const [address, kind] of [
    ["magnet:?xt=urn:btih:abc", "magnet"],
    ["https://site.test/a.torrent?key=1", "torrent"],
    ["https://site.test/A.NZB", "nzb"],
    ["https://site.test/a.nzb.gz", "nzb"],
    ["https://site.test/get/1", "unknown"],
    ["https://site.test/?file=a.torrent", "torrent"],
    ["https://site.test/get.php?id=7&name=A+B.NZB", "nzb"],
    ["https://site.test/get?next=a.torrent.html", "unknown"],
    ["ftp://site.test/a.torrent", null],
    ["javascript:alert(1)", null],
    ["a.torrent", null],
  ] as const) {
    assert.equal(classifyLink(address), kind, address);
  }
});

test("a file's kind, from its content", () => {
  assert.equal(classifyContent(TORRENT, "text/html", "unknown"), "torrent");
  assert.equal(classifyContent(NZB, null, "unknown"), "nzb");
  assert.equal(classifyContent(HTML, null, "torrent"), null);
  assert.equal(
    classifyContent(HTML, "application/x-bittorrent", "unknown"),
    null,
  );
  assert.equal(classifyContent(GZIP, null, "nzb"), "nzb");
  assert.equal(classifyContent(GZIP, "application/x-nzb", "unknown"), "nzb");
  assert.equal(classifyContent(GZIP, "application/gzip", "unknown"), null);
});

test("what is typed in the address bar", () => {
  assert.deepEqual(parseTyped("  "), { kind: "empty" });
  assert.deepEqual(parseTyped(" https://site.test/a.nzb "), {
    kind: "link",
    url: "https://site.test/a.nzb",
    link: "nzb",
  });
  for (const typed of ["words", "a b", "file:///a.nzb"]) {
    assert.deepEqual(parseTyped(typed), { kind: "notALink" }, typed);
  }
});

test("names never carry a query", () => {
  assert.equal(linkName("https://site.test/a%20b.nzb?key=1"), "a b.nzb");
  assert.equal(linkName("https://site.test/?key=1"), "site.test");
  assert.equal(linkName("magnet:?dn=A+file&tr=http://t/key"), "A file");
  assert.equal(linkName("magnet:?tr=http://t/key"), "magnet");
});

test("the name a site's answer gives", () => {
  const bidi = "a\u202egpj.nzb";
  for (const [header, name] of [
    ["attachment; filename=a.nzb", "a.nzb"],
    ["attachment; filename = a b.nzb ; size=3", "a b.nzb"],
    ["filename=a.nzb", "a.nzb"],
    ["attachment; foo; filename=a.nzb", "a.nzb"],
    ['attachment; filename="a; b.nzb"', "a; b.nzb"],
    ['attachment; filename="a \\"b\\".nzb"', 'a "b".nzb'],
    ['attachment; note="filename=b.nzb"; filename=a.nzb', "a.nzb"],
    ["attachment; filename=x; filename*=UTF-8''%C3%A9.nzb", "é.nzb"],
    ["attachment; FILENAME*=utf-8'en'%C3%A9.nzb; filename=x", "é.nzb"],
    ["attachment; filename=x; filename*=ISO-8859-1''%E9.nzb", "é.nzb"],
    // Not to be read, so the plain one counts.
    ["attachment; filename=x; filename*=UTF-8''%E9.nzb", "x"],
    ["attachment; filename=x; filename*=koi8-r''%E9.nzb", "x"],
    // UTF-8 as it is, which a header's text holds byte by byte.
    ['attachment; filename="\u00c3\u00a9.nzb"', "é.nzb"],
    ['attachment; filename="../../a.nzb"', "a.nzb"],
    ["attachment; filename=C:\\dir\\a.nzb", "a.nzb"],
    ["attachment; filename*=UTF-8''..%2Fdir%2Fa.nzb", "a.nzb"],
    ["attachment; filename*=UTF-8''a%00%0A.nzb", "a.nzb"],
    [`attachment; filename*=UTF-8''${encodeURIComponent(bidi)}`, "agpj.nzb"],
    ["attachment; filename=..", null],
    ['attachment; filename=""', null],
    ['attachment; filename="a.nzb', null],
    ["inline", null],
    ["", null],
    [null, null],
  ] as const) {
    assert.equal(dispositionName(header), name, String(header));
  }
  const long = `attachment; filename=${"a".repeat(1000)}`;
  assert.equal(dispositionName(long)?.length, 200);
  assert.equal(dispositionName(long.padEnd(MAX_DISPOSITION + 1)), null);
  const hostile = ";".repeat(MAX_DISPOSITION);
  assert.equal(dispositionName(hostile), null);
  assert.equal(dispositionName('"'.repeat(MAX_DISPOSITION)), null);
});

test("a page's links: only what can be sent, each once, and no more than fit", () => {
  const link = (url: string, text = "") => ({ url, text });
  assert.deepEqual(
    pageLinks([
      link("https://site.test/a.torrent#top", " The \n file "),
      link("https://site.test/a.torrent"),
      link("https://site.test/about"),
      link("mailto:a@site.test"),
      link("magnet:?xt=1&dn=B"),
      { url: 1 },
      null,
    ]),
    [
      {
        url: "https://site.test/a.torrent",
        name: "The file",
        kind: "torrent",
      },
      { url: "magnet:?xt=1&dn=B", name: "B", kind: "magnet" },
    ],
  );
  assert.deepEqual(pageLinks(undefined), []);
  const many = Array.from({ length: 200 }, (_, at) => link(`magnet:?xt=${at}`));
  assert.equal(pageLinks(many).length, MAX_PAGE_LINKS);
});

test("base64 both ways", () => {
  const data = Uint8Array.from({ length: 100_001 }, (_, at) => at % 251);
  assert.equal(toBase64(data), Buffer.from(data).toString("base64"));
  assert.deepEqual(fromBase64(toBase64(data)), data);
});

test("a fetched file is read up to its cap", async () => {
  assert.deepEqual(await readBounded(new Response(NZB), NZB.length), NZB);
  assert.equal(await readBounded(new Response(NZB), NZB.length - 1), null);
  const lying = new Response(NZB, { headers: { "Content-Length": "9999" } });
  assert.equal(await readBounded(lying, 100), null);
});

function sending(first: FetchedFile, second?: FetchedFile) {
  const calls: unknown[] = [];
  const handed: string[] = [];
  const parts: SendParts = {
    fetchFile: async () => first,
    handOver: async (name) => {
      handed.push(name);
    },
    fetchInPage: async (page) => {
      calls.push(["page", page]);
      return second ?? { kind: "refused", why: { reason: "fetchFailed" } };
    },
    submitTorrent: async (input) => {
      calls.push(input);
      return {
        kind: "ok",
        data: { status: "DUPLICATE", torrent: { id: 4, name: "Held" } },
      };
    },
    submitNzb: async (input) => {
      calls.push(input);
      return {
        kind: "ok",
        data: { kind: "refused", name: null, code: "duplicateBlocked" },
      };
    },
  };
  return { parts, calls, handed };
}

const file = (content: Uint8Array): FetchedFile => ({
  kind: "file",
  bytes: content,
  contentType: null,
  name: null,
});
const item = (url: string) => ({ url, name: "" });
const PAGE = { tabId: 7, frameId: 2 };
const URL_NZB = "https://site.test/a.nzb?key=1";

test("each kind goes to its own mutation", async () => {
  const magnet = sending(file(HTML));
  const options = { category: "tv", paused: true };
  assert.deepEqual(
    await sendItem(item("magnet:?dn=A"), PAGE, options, magnet.parts),
    { name: "Held", outcome: { kind: "alreadyAdded" } },
  );
  assert.deepEqual(magnet.calls, [
    { source: { magnet: "magnet:?dn=A" }, category: "tv", paused: true },
  ]);

  const nzb = sending(file(NZB));
  assert.deepEqual(
    await sendItem(item(URL_NZB), PAGE, DEFAULT_OPTIONS, nzb.parts),
    {
      name: "a.nzb",
      outcome: {
        kind: "refused",
        why: { reason: "server", code: "duplicateBlocked" },
      },
    },
  );
  assert.deepEqual(nzb.calls, [
    { nzbBase64: toBase64(NZB), filename: "a.nzb" },
  ]);
  assert.deepEqual(nzb.handed, ["a.nzb"]);
});

test("an item is called what the site's answer calls it", async () => {
  const named: FetchedFile = {
    kind: "file",
    bytes: NZB,
    contentType: null,
    name: "Real.nzb",
  };
  const { parts, handed } = sending(named);
  const at = { url: "https://site.test/index.php?id=1", name: "index.php" };
  const { name } = await sendItem(at, null, DEFAULT_OPTIONS, parts);
  assert.equal(name, "Real.nzb");
  assert.deepEqual(handed, ["Real.nzb"]);
});

test("an NZB is not sent as if it could be paused", async () => {
  const paused = { category: null, paused: true };
  const notPausable = { kind: "refused", why: { reason: "notPausable" } };
  for (const url of [URL_NZB, "https://site.test/get/1"]) {
    const { parts, calls } = sending(file(NZB));
    const { outcome } = await sendItem(item(url), null, paused, parts);
    assert.deepEqual(outcome, notPausable, url);
    assert.deepEqual(calls, []);
  }
});

test("a web page in place of a file is asked for once more in its page", async () => {
  const { parts, calls } = sending(file(HTML), file(NZB));
  await sendItem(item(URL_NZB), PAGE, DEFAULT_OPTIONS, parts);
  assert.deepEqual(calls[0], ["page", PAGE]);
  assert.equal(calls.length, 2);

  const why = async (
    first: FetchedFile,
    page: Page | null,
    second?: FetchedFile,
  ) => {
    const made = sending(first, second);
    const { outcome } = await sendItem(
      item(URL_NZB),
      page,
      DEFAULT_OPTIONS,
      made.parts,
    );
    return { outcome, asked: made.calls.length };
  };
  const refusal = (reason: object) => ({
    kind: "refused" as const,
    why: reason,
  });
  const forbidden = refusal({
    reason: "siteRefused",
    status: 403,
  }) as FetchedFile;
  const tooLarge = refusal({ reason: "tooLarge" }) as FetchedFile;
  assert.deepEqual(await why(file(HTML), null), {
    outcome: refusal({ reason: "notADownload" }),
    asked: 0,
  });
  assert.deepEqual(await why(forbidden, PAGE), {
    outcome: forbidden,
    asked: 1,
  });
  assert.deepEqual(await why(forbidden, PAGE, tooLarge), {
    outcome: tooLarge,
    asked: 1,
  });
  assert.deepEqual(await why(tooLarge, PAGE), { outcome: tooLarge, asked: 0 });
});

test("sends run one at a time, in order, past one that throws", async () => {
  const queue = new SendQueue();
  const events: string[] = [];
  const each = async (name: string) => {
    events.push(`start ${name}`);
    await Promise.resolve();
    events.push(`end ${name}`);
    return name.toUpperCase();
  };
  const first = queue.run(["a", "b"], each);
  const broken = queue.run(["x"], async () => {
    throw new Error("broken");
  });
  const second = queue.run(["c"], each);
  await assert.rejects(broken);
  assert.deepEqual(await first, ["A", "B"]);
  assert.deepEqual(await second, ["C"]);
  assert.deepEqual(events, [
    "start a",
    "end a",
    "start b",
    "end b",
    "start c",
    "end c",
  ]);
});

test("asking how to send", () => {
  const run = (...events: AskEvent[]) => events.reduce(nextAsk, ASKING);
  const ready: AskEvent = {
    kind: "categories",
    categories: { kind: "ready", names: ["tv", "books"] },
  };
  // Not offered yet, so not taken.
  assert.deepEqual(run({ kind: "category", name: "tv" }), ASKING);
  assert.deepEqual(
    run(
      ready,
      { kind: "category", name: "tv" },
      { kind: "paused", paused: true },
      { kind: "send" },
      { kind: "cancel" },
    ),
    { kind: "sent", options: { category: "tv", paused: true } },
  );
  assert.deepEqual(run({ kind: "cancel" }, { kind: "send" }), {
    kind: "cancelled",
  });
  // It can be sent though the categories did not come.
  assert.deepEqual(
    run(
      { kind: "categories", categories: { kind: "failed" } },
      { kind: "send" },
    ),
    { kind: "sent", options: DEFAULT_OPTIONS },
  );
});

test("adding paused is offered for torrents alone", () => {
  assert.equal(canAddPaused([item("magnet:?a")]), true);
  assert.equal(canAddPaused([item("magnet:?a"), item(URL_NZB)]), false);
  assert.equal(canAddPaused([item("https://site.test/get/1")]), false);
});

test("categories are kept for a few minutes", () => {
  const held = { at: 1000, names: ["tv"] };
  assert.deepEqual(freshCategories(held, 1000), ["tv"]);
  assert.equal(freshCategories(held, 1000 + CATEGORIES_FRESH_MS), null);
  assert.equal(freshCategories(held, 999), null);
  assert.equal(freshCategories(null, 0), null);
});
