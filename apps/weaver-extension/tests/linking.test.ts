// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { parseAddress, sitePattern } from "../src/address.ts";
import { linkWeaver, type LinkParts } from "../src/linking.ts";
import { randomText, s256Challenge } from "../src/pkce.ts";
import { linkTurn } from "../src/store.ts";
import { toWireCode, WeaverClient, type Fetch } from "../src/weaver.ts";
import { LINK, memory } from "./memory.ts";

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status });

const tokens = (turn: number) => ({
  access_token: `access-${turn}`,
  refresh_token: `refresh-${turn}`,
  expires_in: 900,
  scope: "admin",
});

test("a Weaver's address", () => {
  assert.equal(parseAddress("weaver:9090")?.base, "http://weaver:9090");
  assert.equal(
    parseAddress("https://weaver.test/base/?a#b")?.base,
    "https://weaver.test/base",
  );
  for (const typed of ["", "ftp://weaver", "http://a:b@weaver", "http://"]) {
    assert.equal(parseAddress(typed), null, typed);
  }
  assert.equal(
    sitePattern("http://weaver.test:9090/a"),
    "http://weaver.test/*",
  );
  assert.equal(sitePattern("https://weaver.test/a"), "https://weaver.test/*");
  assert.equal(sitePattern("magnet:?xt=a"), null);
});

test("PKCE: the published example, and 43 characters", async () => {
  assert.equal(
    await s256Challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
    "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
  );
  assert.match(randomText(), /^[A-Za-z0-9_-]{43}$/);
  assert.notEqual(randomText(), randomText());
});

const REDIRECT = "https://abc.chromiumapp.org/";

function linking(base = "http://weaver.test:9090", issuer = base) {
  const asked: { url: string; init: RequestInit }[] = [];
  let challenge = "";
  const parts: LinkParts = {
    now: () => 0,
    clientName: "Weaver extension",
    redirectUri: REDIRECT,
    fetch: async (url, init) => {
      asked.push({ url, init });
      if (url.includes("/.well-known/")) {
        return json({
          issuer,
          authorization_endpoint: `${issuer}/oauth/authorize`,
          token_endpoint: `${issuer}/oauth/token`,
          revocation_endpoint: `${issuer}/oauth/revoke`,
          registration_endpoint: `${issuer}/oauth/register`,
        });
      }
      if (url.endsWith("/oauth/register")) {
        return json({ client_id: "client" }, 201);
      }
      const form = new URLSearchParams(String(init.body));
      const proof = createHash("sha256")
        .update(form.get("code_verifier") ?? "")
        .digest("base64url");
      return proof === challenge && form.get("code") === "code"
        ? json(tokens(1))
        : json({ error: "invalid_grant" }, 400);
    },
    authorize: async (url) => {
      const query = new URL(url).searchParams;
      challenge = query.get("code_challenge") ?? "";
      assert.equal(query.get("scope"), "admin");
      return `${REDIRECT}?code=code&state=${query.get("state")}`;
    },
  };
  return { parts, asked };
}

test("linking ends with a pair of tokens", async () => {
  const { parts, asked } = linking("http://weaver.test:9090/base");
  const address = parseAddress("weaver.test:9090/base/");
  assert.ok(address);
  const linked = await linkWeaver(address, parts);
  assert.ok(linked.kind === "ok");
  assert.equal(linked.link.refreshToken, "refresh-1");
  assert.equal(linked.link.expiresAt, 900_000);
  assert.equal(
    asked[0]?.url,
    "http://weaver.test:9090/.well-known/oauth-authorization-server/base",
  );
  assert.ok(asked.every(({ init }) => init.credentials === "omit"));
});

test("linking refuses what is not this Weaver's answer", async () => {
  const address = parseAddress("weaver.test:9090");
  assert.ok(address);
  const why = async (parts: LinkParts) => {
    const linked = await linkWeaver(address, parts);
    return linked.kind === "no" ? linked.why : null;
  };
  assert.deepEqual(
    await why(linking("http://weaver.test:9090", "http://evil.test").parts),
    { reason: "addressMismatch" },
  );
  const { parts } = linking();
  const ending = (ended: string | null) =>
    why({ ...parts, authorize: async () => ended });
  assert.deepEqual(await ending(null), { reason: "cancelled" });
  assert.deepEqual(await ending(`${REDIRECT}?code=code&state=other`), {
    reason: "notOurAnswer",
  });
  assert.deepEqual(
    await why({ ...parts, fetch: async () => new Response("<html>") }),
    { reason: "notWeaver" },
  );
  assert.deepEqual(
    await why({
      ...parts,
      authorize: async (url) =>
        `${REDIRECT}?error=access_denied&state=${new URL(url).searchParams.get("state")}`,
    }),
    { reason: "cancelled" },
  );
});

/** A Weaver that takes only the newest pair, as the real one does. */
function rotating() {
  let turn = 1;
  const refreshed: string[] = [];
  const fetch: Fetch = async (url, init) => {
    if (url.endsWith("/graphql")) {
      const { Authorization } = init.headers as Record<string, string>;
      return Authorization === `Bearer access-${turn}`
        ? json({ data: { ok: true } })
        : json({ code: "UNAUTHORIZED" }, 401);
    }
    const token = new URLSearchParams(String(init.body)).get("refresh_token");
    refreshed.push(token ?? "");
    if (token !== `refresh-${turn}`)
      return json({ error: "invalid_grant" }, 400);
    turn += 1;
    return json(tokens(turn));
  };
  return { fetch, refreshed, expire: () => (turn += 10) };
}

test("many calls at once renew an ended token once", async () => {
  const { local, writes } = memory();
  await local.set({ link: LINK });
  const server = rotating();
  const client = new WeaverClient({
    fetch: server.fetch,
    now: () => LINK.expiresAt,
    local,
  });
  const answers = await Promise.all([1, 2, 3].map(() => client.call("{ a }")));
  assert.ok(answers.every(({ kind }) => kind === "ok"));
  assert.deepEqual(server.refreshed, ["refresh-1"]);
  // The new pair took the old one's place in a single write.
  assert.equal(writes.length, 2);
  const kept = await local.get("link");
  assert.equal(kept?.accessToken, "access-2");
  assert.equal(kept?.refreshToken, "refresh-2");
});

test("a link that Weaver ended is forgotten, and says so", async () => {
  const { local } = memory();
  await local.set({ link: LINK });
  const server = rotating();
  server.expire();
  const client = new WeaverClient({ fetch: server.fetch, now: () => 0, local });
  assert.deepEqual(await client.call("{ a }"), { kind: "linkEnded" });
  assert.equal(await local.get("link"), null);
  assert.equal(await local.get("linkEnded"), true);
  assert.deepEqual(await client.call("{ a }"), { kind: "notLinked" });
});

test("a Weaver that does not answer keeps its link", async () => {
  const { local } = memory();
  await local.set({ link: LINK });
  const client = new WeaverClient({
    fetch: async () => {
      throw new DOMException("", "TimeoutError");
    },
    now: () => LINK.expiresAt,
    local,
  });
  const timedOut = { kind: "noAnswer", cause: "timedOut" };
  assert.deepEqual(await client.call("{ a }"), timedOut);
  assert.deepEqual(await local.get("link"), LINK);
});

test("a refusal is its code", async () => {
  const { local } = memory();
  await local.set({ link: LINK });
  const client = new WeaverClient({
    fetch: async () =>
      json({
        errors: [{ message: "words", extensions: { code: "FORBIDDEN" } }],
      }),
    now: () => 0,
    local,
  });
  assert.deepEqual(await client.call("{ a }"), {
    kind: "refused",
    code: "forbidden",
  });
});

test("a code that is not known says nothing of itself", () => {
  assert.equal(toWireCode("TORRENTS_DISABLED"), "torrentsOff");
  assert.equal(toWireCode("invalid_grant"), "invalidGrant");
  for (const code of ["NEW_CODE", "toString", "", 7, null, undefined, {}]) {
    assert.equal(toWireCode(code), "unknown", String(code));
  }
});

test("a refresh that got no answer is tried again by the next call", async () => {
  const { local, writes } = memory();
  await local.set({ link: LINK });
  const server = rotating();
  let down = true;
  const client = new WeaverClient({
    fetch: async (url, init) => {
      if (down) throw new TypeError("unreachable");
      return server.fetch(url, init);
    },
    now: () => LINK.expiresAt,
    local,
  });
  const none = { kind: "noAnswer", cause: "unreachable" };
  assert.deepEqual(await client.call("{ a }"), none);
  assert.equal(writes.length, 1);
  down = false;
  assert.equal((await client.call("{ a }")).kind, "ok");
  assert.deepEqual(server.refreshed, ["refresh-1"]);
});

test("a new token is no new link", () => {
  const renewed = { ...LINK, accessToken: "access-2" };
  const other = { ...LINK, base: "http://other.test" };
  assert.equal(linkTurn(undefined), "same");
  assert.equal(linkTurn({ oldValue: LINK, newValue: renewed }), "same");
  assert.equal(linkTurn({ newValue: LINK }), "made");
  assert.equal(linkTurn({ oldValue: LINK, newValue: other }), "made");
  assert.equal(linkTurn({ oldValue: LINK }), "ended");
});
