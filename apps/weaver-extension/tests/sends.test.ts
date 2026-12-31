// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  badgeOf,
  beginSends,
  changeSend,
  decideSend,
  interruptSends,
  MAX_SENDS,
  MAX_UNDER_WAY,
  SendBook,
  underWay,
  type HeldSend,
} from "../src/sends.ts";
import { memory } from "./memory.ts";

const ids = () => {
  let last = 0;
  return () => String(++last);
};
const item = (url: string) => ({ url, name: url });
const A = item("https://site.test/a.torrent");
const added = { kind: "added", id: 1 } as const;
const done = (id: string): HeldSend => ({
  id,
  name: id,
  life: { kind: "done", outcome: added },
});

test("the same address, while it is under way, is the same send", () => {
  const first = beginSends([], [A], null, ids());
  assert.deepEqual(first.going, [{ id: "1", item: A }]);
  const going = underWay(first.held);
  assert.deepEqual(decideSend(going, `${A.url}#part`), {
    kind: "join",
    id: "1",
  });
  assert.deepEqual(decideSend(going, `${A.url}?key=1`), { kind: "begin" });

  const again = beginSends(first.held, [A], null, ids());
  assert.deepEqual(again.going, []);
  assert.deepEqual(again.held, first.held);

  const ended = changeSend(first.held, "1", ({ id }) => done(id));
  assert.equal(beginSends(ended, [A], null, ids()).going.length, 1);
  // Twice in one batch is once as well.
  assert.equal(beginSends([], [A, A], null, ids()).going.length, 1);
});

test("a magnet has nothing to be fetched", () => {
  const { held } = beginSends([], [item("magnet:?xt=1"), A], null, ids());
  assert.deepEqual(
    held.map(({ life }) => life.kind),
    ["sending", "fetching"],
  );
});

test("the oldest ended send is dropped, and none under way", () => {
  const old = Array.from({ length: MAX_SENDS }, (_, at) => done(`old-${at}`));
  const { held } = beginSends(old, [A], null, ids());
  assert.equal(held.length, MAX_SENDS);
  assert.equal(held[0]?.name, A.name);
  assert.equal(held.at(-1)?.id, `old-${MAX_SENDS - 2}`);

  const many = Array.from({ length: MAX_UNDER_WAY + 3 }, (_, at) =>
    item(`https://site.test/${at}.nzb`),
  );
  const full = beginSends(old, many, null, ids());
  assert.equal(full.going.length, MAX_UNDER_WAY);
  assert.equal(full.held.length, MAX_UNDER_WAY);
  assert.equal(full.ended.length, 3);
  assert.deepEqual(full.ended[0]?.outcome, {
    kind: "refused",
    why: { reason: "tooMany" },
  });
});

test("the badge counts what is under way, then says of a refusal", () => {
  const { held } = beginSends([done("x")], [A, item("magnet:?a")], null, ids());
  assert.deepEqual(badgeOf(held, true), { kind: "count", count: 2 });
  assert.deepEqual(badgeOf([done("x")], true), { kind: "refused" });
  assert.deepEqual(badgeOf([done("x")], false), { kind: "none" });
  assert.deepEqual(badgeOf(null, null), { kind: "none" });
});

test("a stopped background leaves nothing under way", () => {
  const { held } = beginSends([done("x")], [A], null, ids());
  const [first, last] = interruptSends(held);
  assert.deepEqual(first?.life, {
    kind: "done",
    outcome: { kind: "refused", why: { reason: "interrupted" } },
  });
  assert.deepEqual(last, done("x"));
});

test("a send's life is stored as it goes, whoever writes at once", async () => {
  const { session } = memory();
  const book = new SendBook(session, ids());
  const kinds = async () =>
    ((await session.get("sends")) ?? []).map(({ life }) => life.kind);
  const [one, two] = await Promise.all([
    book.begin([A], null),
    book.begin([A], null),
  ]);
  assert.equal(one.going.length + two.going.length, 1);
  assert.deepEqual(await kinds(), ["fetching"]);
  await book.handOver("1", "Name");
  assert.deepEqual(await kinds(), ["sending"]);
  await book.end("1", { name: "Name", outcome: added });
  assert.deepEqual(await session.get("sends"), [
    { id: "1", name: "Name", life: { kind: "done", outcome: added } },
  ]);
  assert.equal(await session.get("refusedUnseen"), null);
  await book.begin([A], { reason: "permissionDenied" });
  assert.equal(await session.get("refusedUnseen"), true);
});
