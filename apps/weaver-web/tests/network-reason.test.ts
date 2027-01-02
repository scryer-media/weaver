// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { reasonText, type NetworkReason } from "../src/lib/network-reason.ts";
import { englishTranslate as t } from "./english-translate.ts";

const refused = {
  code: "CONNECTION_REFUSED",
  params: {},
  message: "daemon words",
} as const;

test("a leg with no reason says nothing", () => {
  assert.equal(reasonText(t, []), null);
});

test("a reason with no words of ours reads as the daemon says it", () => {
  const down: NetworkReason = {
    code: "INTERFACE_DOWN",
    message: "Interface is down",
  };
  assert.equal(reasonText(t, [down]), "Interface is down");
});

test("a proxy's failure reads by its code, after who it is of", () => {
  const sentence = t("next.proxyFault.CONNECTION_REFUSED");
  const of = (reason: Partial<NetworkReason>) =>
    reasonText(t, [
      { code: "PROXY_FAILING", message: "whole", fault: refused, ...reason },
    ]);
  assert.equal(of({}), sentence);
  assert.equal(
    of({ code: "POOL_FAILING", member: "wg-6" }),
    `wg-6: ${sentence}`,
  );
  assert.equal(
    of({ code: "EVERY_RUNG_FAILING", proxyId: 3 }),
    `Proxy #3: ${sentence}`,
  );
});

test("the I2P router reads by its state, then the leg's own reason", () => {
  const router = (
    state: "READY" | "BLOCKED",
    blockedReason: "NEEDS_DNS" | null,
    outboundOnly: boolean,
  ): NetworkReason => ({
    code: "I2P_ROUTER",
    message: "whole",
    router: { state, blockedReason, outboundOnly },
  });
  assert.equal(
    reasonText(t, [router("READY", null, true)]),
    "I2P router: Ready · Outbound only",
  );
  assert.equal(
    reasonText(t, [
      router("BLOCKED", "NEEDS_DNS", false),
      { code: "QUOTA_REACHED", message: "Quota reached" },
    ]),
    "I2P router: No DNS profile chosen · Quota reached",
  );
});
