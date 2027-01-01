// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { runInNewContext } from "node:vm";
import {
  applyBrowsing,
  readProbe,
  type BrowsingParts,
} from "../src/browsing.ts";
import {
  answerChallenge,
  basicAuthorization,
  CHECK_HOST,
  parseHost,
  proxiedHost,
  proxyPac,
  usableProxy,
  type ProxyConfig,
} from "../src/hosts.ts";
import { checkProxyFields, parsePrefill } from "../src/proxy-form.ts";
import { LINK, memory } from "./memory.ts";

const PROXY: ProxyConfig = {
  host: "weaver.test",
  port: 4444,
  checkHost: CHECK_HOST,
};
const LOGIN = { username: "weaver", password: "secret" };

const HOSTS: [string, boolean][] = [
  ["stats.i2p", true],
  ["STATS.I2P", true],
  ["stats.i2p.", true],
  ["a.b32.i2p", true],
  [CHECK_HOST, true],
  ["i2p", false],
  ["stats.i2p..", false],
  ["stats.i2p.example.com", false],
  ["noti2p", false],
  [`x.${CHECK_HOST}`, false],
  ["weaver.test", false],
];

test("only I2P names and the check host go through the proxy", () => {
  for (const [host, through] of HOSTS) {
    assert.equal(proxiedHost(host, CHECK_HOST), through, host);
  }
});

test("the PAC file decides as the host rule does", () => {
  for (const proxy of [PROXY, { ...PROXY, host: "[fd00::1]", port: 1 }]) {
    const pac = proxyPac(proxy);
    for (const [host, through] of HOSTS) {
      const said = runInNewContext(
        `${pac}; FindProxyForURL(${JSON.stringify(`http://${host}/`)}, ${JSON.stringify(host)})`,
      );
      const expected = through ? `PROXY ${proxy.host}:${proxy.port}` : "DIRECT";
      assert.equal(said, expected, host);
    }
  }
});

test("a proxy host is a name or an IP address", () => {
  for (const [typed, host] of [
    ["localhost", "localhost"],
    [" Weaver.Local ", "weaver.local"],
    ["weaver.local.", "weaver.local"],
    ["192.168.1.5", "192.168.1.5"],
    ["fd00::1", "[fd00::1]"],
    ["[FD00::1]", "[fd00::1]"],
    ["", null],
    ["http://weaver", null],
    ["weaver:4444", null],
    ["[::1]:4444", null],
    ["user@weaver", null],
    ["weaver/path", null],
    ['we"aver', null],
    ["two words", null],
  ] as const) {
    assert.equal(parseHost(typed), host, typed);
  }
  assert.equal(usableProxy(PROXY), true);
  assert.equal(usableProxy({ ...PROXY, port: 0 }), false);
  assert.equal(usableProxy({ ...PROXY, checkHost: '"; x' }), false);
});

test("the login goes to the proxy alone, and once", () => {
  const ours = { isProxy: true, host: "weaver.test", port: 4444 };
  const login = { kind: "login", login: LOGIN };
  assert.deepEqual(answerChallenge(ours, PROXY, LOGIN, false), login);
  assert.deepEqual(answerChallenge(ours, PROXY, LOGIN, true), {
    kind: "refused",
  });
  assert.deepEqual(answerChallenge(ours, PROXY, null, false), {
    kind: "refused",
  });
  for (const other of [
    { ...ours, isProxy: false },
    { ...ours, host: "other.test" },
    { ...ours, port: 4445 },
  ]) {
    assert.deepEqual(answerChallenge(other, PROXY, LOGIN, false), {
      kind: "notOurs",
    });
  }
  assert.deepEqual(answerChallenge(ours, null, LOGIN, false), {
    kind: "notOurs",
  });
  assert.deepEqual(
    answerChallenge(
      { ...ours, host: "fd00::1" },
      { host: "[fd00::1]", port: 4444 },
      LOGIN,
      false,
    ),
    login,
  );
  assert.equal(
    basicAuthorization({ username: "a", password: "é" }),
    `Basic ${Buffer.from("a:é").toString("base64")}`,
  );
});

test("the proxy fields are checked one by one", () => {
  const nothing = { address: null, login: null };
  const typed = { host: "weaver", port: "", username: "", password: "" };
  assert.deepEqual(checkProxyFields(typed, nothing, false), {
    kind: "ok",
    address: { host: "weaver", port: 4444 },
    login: null,
  });
  const faults = (fields: object, held = nothing, linked = false) => {
    const checked = checkProxyFields({ ...typed, ...fields }, held, linked);
    return checked.kind === "faults" ? checked.faults : null;
  };
  assert.deepEqual(faults({ host: "" }), { host: "required" });
  assert.deepEqual(faults({ host: "a b", port: "0" }), {
    host: "invalid",
    port: "invalid",
  });
  assert.deepEqual(faults({ port: "65536" }), { port: "invalid" });
  assert.deepEqual(faults({ port: "80a" }), { port: "invalid" });
  assert.deepEqual(faults({ username: "a:b", password: "x" }), {
    username: "invalid",
  });
  assert.deepEqual(faults({ username: "a" }), { password: "required" });
  assert.deepEqual(faults({ password: "x" }), { username: "required" });
});

test("a held password stays with its host and username", () => {
  const held = { address: { host: "weaver", port: 4444 }, login: LOGIN };
  const typed = { host: "weaver", port: "1", username: "weaver", password: "" };
  assert.deepEqual(checkProxyFields(typed, held, false), {
    kind: "ok",
    address: { host: "weaver", port: 1 },
    login: LOGIN,
  });
  for (const change of [{ host: "other" }, { username: "other" }]) {
    assert.deepEqual(checkProxyFields({ ...typed, ...change }, held, false), {
      kind: "faults",
      faults: { password: "required" },
    });
  }
  // Linked: host and port are Weaver's, and the manual ones stay as held.
  assert.deepEqual(
    checkProxyFields({ ...typed, host: "shown", port: "9" }, held, true),
    { kind: "ok", ...held },
  );
});

test("the page's address fills in host, port and user, never a password", () => {
  assert.deepEqual(parsePrefill("#host=weaver&port=4444&user=a&password=x"), {
    host: "weaver",
    port: "4444",
    username: "a",
  });
  assert.deepEqual(parsePrefill("#port=1"), {
    host: null,
    port: "1",
    username: null,
  });
  for (const hash of ["", "#", "#password=x", `#host=${"a".repeat(300)}`]) {
    assert.equal(parsePrefill(hash), null, hash);
  }
});

type Overrides = Partial<Pick<BrowsingParts, "read" | "probe" | "hasAccess">>;

function browsing(overrides: Overrides = {}, controlled = true) {
  const { local, session } = memory();
  const calls: string[] = [];
  const parts: BrowsingParts = {
    local,
    session,
    proxy: {
      set: async ({ host, port }) => {
        calls.push(`${host}:${port}`);
        return controlled;
      },
      clear: async () => void calls.push("clear"),
    },
    hasAccess: async () => true,
    read: async () => ({
      kind: "ok",
      data: {
        enabled: true,
        port: 5000,
        listener: "LISTENING",
        checkHost: CHECK_HOST,
      },
    }),
    probe: async () => "reached",
    ...overrides,
  };
  return { parts, local, session, calls };
}

test("a typed proxy works without a link", async () => {
  const { parts, local, calls } = browsing();
  assert.deepEqual(await applyBrowsing(parts, false), {
    kind: "notConfigured",
  });
  assert.deepEqual(calls.splice(0), ["clear"]);
  await local.set({ manual: { host: "typed", port: 4444 } });
  assert.deepEqual(await applyBrowsing(parts, false), { kind: "on" });
  assert.deepEqual(calls.splice(0), ["typed:4444"]);
  await local.set({ switchedOn: false });
  assert.deepEqual(await applyBrowsing(parts, false), { kind: "off" });
  assert.deepEqual(calls, ["clear"]);
});

test("a linked Weaver's proxy takes the typed one's place", async () => {
  const { parts, local, calls } = browsing();
  await local.set({ manual: { host: "typed", port: 4444 }, link: LINK });
  assert.deepEqual(await applyBrowsing(parts, false), { kind: "on" });
  assert.deepEqual(calls.splice(0), ["weaver.test:5000"]);
  await local.remove("link");
  await applyBrowsing(parts, false);
  assert.deepEqual(calls, ["typed:4444"]);
});

test("the proxy stays set while the linked Weaver does not answer", async () => {
  const { parts, local, calls } = browsing({
    read: async () => ({ kind: "noAnswer", cause: "timedOut" }),
  });
  await local.set({ link: LINK, weaverProxy: { ...PROXY, port: 5000 } });
  assert.deepEqual(await applyBrowsing(parts, false), { kind: "notListening" });
  assert.deepEqual(calls, ["weaver.test:5000"]);
});

test("each other state of the proxy", async () => {
  const data = { enabled: true, port: 1, checkHost: CHECK_HOST };
  const off = browsing({
    read: async () => ({
      kind: "ok",
      data: { ...data, enabled: false, listener: "OFF" },
    }),
  });
  await off.local.set({ link: LINK });
  assert.deepEqual(await applyBrowsing(off.parts, false), {
    kind: "browsingOff",
  });
  assert.deepEqual(off.calls, ["clear"]);

  const failed = browsing({
    read: async () => ({ kind: "ok", data: { ...data, listener: "FAILED" } }),
  });
  await failed.local.set({ link: LINK });
  assert.deepEqual(await applyBrowsing(failed.parts, false), {
    kind: "notListening",
  });

  const elsewhere = browsing({}, false);
  await elsewhere.local.set({ link: LINK });
  assert.deepEqual(await applyBrowsing(elsewhere.parts, false), {
    kind: "controlledElsewhere",
  });
});

test("a refused login is tried again only when asked to", async () => {
  let probes = 0;
  const { parts, local } = browsing({
    probe: async () => {
      probes += 1;
      return "loginRefused";
    },
  });
  await local.set({ manual: { host: "typed", port: 4444 } });
  for (const [retry, expected] of [
    [false, 1],
    [false, 1],
    [true, 2],
  ] as const) {
    assert.deepEqual(await applyBrowsing(parts, retry), {
      kind: "loginRefused",
    });
    assert.equal(probes, expected);
  }
  assert.equal(readProbe(204), "reached");
  assert.equal(readProbe(407), "loginRefused");
  assert.equal(readProbe(429), "loginRefused");
  assert.equal(readProbe(503), "unreachable");
});
