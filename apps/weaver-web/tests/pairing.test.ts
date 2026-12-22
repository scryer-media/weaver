// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  capturePairFragment,
  claimPairCode,
} from "../src/lib/pair-fragment.ts";
import {
  formatCountdown,
  formatPairCode,
  isWholePairCode,
  pairingView,
  pairLink,
  pairProblemOf,
  PLATFORM_LABELS,
  secondsLeft,
  seenLabel,
  sendPairCode,
  serverAddress,
} from "../src/lib/pairing.ts";

const settled = () => new Promise((resolve) => setTimeout(resolve, 0));

test("a pairing code in the address is held once and taken out of the address", async () => {
  const replaced: string[] = [];
  const history = {
    state: null,
    replaceState: (_state: unknown, _title: string, url: string) => {
      replaced.push(url);
    },
  };
  const at = (hash: string) =>
    capturePairFragment({ hash, pathname: "/pair", search: "" }, history);

  at("#pair=K7P2XQ");
  assert.deepEqual(replaced, ["/pair"]);
  assert.equal(claimPairCode(), "K7P2XQ");
  assert.equal(claimPairCode(), "K7P2XQ");
  await settled();
  assert.equal(claimPairCode(), null);

  for (const hash of ["#pair=", "#pair=<b>", `#pair=${"A".repeat(17)}`]) {
    replaced.length = 0;
    at(hash);
    assert.deepEqual(replaced, ["/pair"], hash);
    assert.equal(claimPairCode(), null, hash);
  }
  // Another page's fragment is its own.
  replaced.length = 0;
  at("#setup-code=K7PM-2XQR");
  assert.deepEqual(replaced, []);
});

test("a code is typed in capitals, three and three", () => {
  assert.equal(formatPairCode("k7"), "K7");
  assert.equal(formatPairCode("k7p"), "K7P");
  assert.equal(formatPairCode("k7p2"), "K7P-2");
  assert.equal(formatPairCode(" k7p 2xq "), "K7P-2XQ");
  assert.equal(formatPairCode("K7P-2XQ9"), "K7P-2XQ");
  assert.equal(isWholePairCode("K7P-2X"), false);
  assert.equal(isWholePairCode("K7P-2XQ"), true);
});

test("the address and the QR code's link name the device on the network", () => {
  const address = serverAddress("192.168.1.52", "9090");
  assert.equal(address, "http://192.168.1.52:9090");
  assert.equal(
    pairLink(address, "K7P2XQ"),
    "http://192.168.1.52:9090/pair#pair=K7P2XQ",
  );
});

test("a countdown stops at none", () => {
  assert.equal(formatCountdown(secondsLeft(232_000, 0)), "3:52");
  assert.equal(formatCountdown(secondsLeft(48_000, 0)), "0:48");
  assert.equal(formatCountdown(secondsLeft(1_000, 5_000)), "0:00");
});

test("a refused code is told apart by its code alone", () => {
  const kind = (payload: unknown) => pairProblemOf(payload, 1_000).kind;
  assert.equal(kind({ code: "PAIR_CODE_WRONG", error: "paused" }), "wrong");
  assert.equal(kind({ code: "PAIRING_CLOSED" }), "closed");
  assert.equal(kind({ code: "OTHER_DEVICES_OFF" }), "off");
  assert.equal(kind({ code: "PAIRED_DEVICES_FULL" }), "full");
  assert.equal(kind({ code: "INTERNAL" }), "failed");
  assert.equal(kind({ error: "PAIR_CODE_WRONG" }), "failed");
  assert.equal(kind(null), "failed");
  assert.deepEqual(
    pairProblemOf({ code: "PAIRING_PAUSED", retryAfterSeconds: 48 }, 1_000),
    { kind: "paused", until: 49_000 },
  );
});

test("the code goes in the request's body, without its dash", async (t) => {
  const calls: { url: string; init: RequestInit }[] = [];
  let answer = Response.json({ ok: true });
  t.mock.method(globalThis, "fetch", async (url: string, init: RequestInit) => {
    calls.push({ url, init });
    return answer;
  });
  const base = "http://192.168.1.52:9090/";
  assert.deepEqual(await sendPairCode("K7P-2XQ", base), { ok: true });
  assert.equal(calls[0]!.url, "http://192.168.1.52:9090/api/pair");
  assert.equal(calls[0]!.init.body, '{"code":"K7P2XQ"}');

  answer = Response.json({ code: "PAIR_CODE_WRONG" }, { status: 401 });
  assert.deepEqual(await sendPairCode("K7P-2XQ", base), {
    ok: false,
    problem: { kind: "wrong" },
  });
  t.mock.method(globalThis, "fetch", async () => {
    throw new TypeError("offline");
  });
  assert.deepEqual(await sendPairCode("K7P-2XQ", base), {
    ok: false,
    problem: { kind: "unreachable" },
  });
});

test("the TV shows a code only with an address to use it at", () => {
  const open = { code: "K7P2XQ", expiresAt: 9, pausedUntil: null };
  const address = "http://192.168.1.52:9090";
  assert.equal(pairingView(undefined, open, false).kind, "waiting");
  assert.equal(pairingView(null, open, false).kind, "noNetwork");
  assert.equal(pairingView(address, null, false).kind, "waiting");
  assert.equal(pairingView(address, null, true).kind, "failed");
  assert.deepEqual(pairingView(address, open, false), {
    kind: "open",
    address,
    code: "K7P2XQ",
    expiresAt: 9,
  });
  assert.deepEqual(
    pairingView(
      address,
      { code: null, expiresAt: null, pausedUntil: 7 },
      false,
    ),
    { kind: "paused", address, until: 7 },
  );
});

test("a device was here today at a time, yesterday, or on a day", () => {
  const t = (key: string) => key;
  const now = new Date(2026, 11, 22, 12).getTime();
  const today = seenLabel(t, new Date(2026, 11, 22, 9, 14).getTime(), now);
  assert.match(today, /^next\.day\.today .*9.14/);
  assert.equal(
    seenLabel(t, new Date(2026, 11, 21, 23, 59).getTime(), now),
    "next.day.yesterday",
  );
  assert.match(seenLabel(t, new Date(2026, 10, 3).getTime(), now), /3/);
  assert.match(seenLabel(t, new Date(2025, 10, 3).getTime(), now), /2025/);
  assert.equal(new Set(Object.values(PLATFORM_LABELS)).size, 8);
});
