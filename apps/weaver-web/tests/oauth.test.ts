// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import {
  accessLabel,
  oauthProblemText,
  readAuthorizationRequest,
  redirectHost,
  sendDecision,
} from "../src/lib/oauth.ts";
import { englishTranslate as t } from "./english-translate.ts";

test("the address is read as it was sent", () => {
  assert.deepEqual(
    readAuthorizationRequest(
      "?response_type=code&client_id=abc&redirect_uri=https%3A%2F%2Fapp.example.test%2Flinked%3Fa%3D1%26b%3D2&scope=control&state=a%20b%26c&code_challenge=x-_y&code_challenge_method=S256",
    ),
    {
      responseType: "code",
      clientId: "abc",
      redirectUri: "https://app.example.test/linked?a=1&b=2",
      scope: "control",
      state: "a b&c",
      codeChallenge: "x-_y",
      codeChallengeMethod: "S256",
    },
  );
  assert.equal(readAuthorizationRequest("").clientId, null);
});

test("the host is the one the browser would go to", () => {
  assert.equal(redirectHost("https://app.example.test/x"), "app.example.test");
  assert.equal(redirectHost("http://192.0.2.7:8080/x"), "192.0.2.7:8080");
  assert.equal(
    redirectHost("https://weaver.example.test@elsewhere.example.test/"),
    "elsewhere.example.test",
  );
  assert.equal(redirectHost("nowhere"), "");
  assert.equal(redirectHost(null), "");
});

test("each access level has its label, and any other is shown as asked", () => {
  assert.equal(accessLabel(t, "read"), t("next.security.scope.read"));
  assert.equal(accessLabel(t, "CONTROL"), t("next.security.scope.control"));
  assert.equal(accessLabel(t, "admin"), t("next.security.scope.admin"));
  assert.equal(accessLabel(t, "read admin"), "read admin");
  assert.equal(accessLabel(t, "constructor"), "constructor");
  assert.equal(accessLabel(t, null), "—");
});

test("the codes the server refuses an app with have their text", () => {
  const api = readFileSync(
    new URL(
      "../../../server/crates/weaver-server-api/src/refusal_code.rs",
      import.meta.url,
    ),
    "utf8",
  );
  const failed = t("next.oauth.failed");
  for (const code of ["OAUTH_CLIENT_UNKNOWN", "OAUTH_REDIRECT_MISMATCH"]) {
    assert.ok(api.includes(`"${code}"`), code);
    assert.notEqual(oauthProblemText(t, code), failed);
  }
  assert.notEqual(oauthProblemText(t, "invalid_client"), failed);
  assert.notEqual(oauthProblemText(t, "invalid_redirect_uri"), failed);
  assert.equal(oauthProblemText(t, "server_error"), failed);
  assert.equal(oauthProblemText(t, undefined), failed);
});

test("an answer goes to Weaver, and only its address is followed", async (context) => {
  const request = readAuthorizationRequest("?client_id=abc&state=s");
  const globals = globalThis as { document?: unknown };
  const before = globals.document;
  globals.document = { baseURI: "https://weaver.example.test/weaver/" };
  context.after(() => {
    globals.document = before;
  });
  let sent: { url: string; init: RequestInit } | null = null;
  let answer = new Response();
  context.mock.method(
    globalThis,
    "fetch",
    (url: URL | string, init: RequestInit) => {
      sent = { url: String(url), init };
      return Promise.resolve(answer);
    },
  );
  const decide = (status: number, body: unknown) => {
    answer = new Response(JSON.stringify(body), { status });
    return sendDecision(request, true, { "X-Weaver-Csrf": "proof" });
  };

  assert.deepEqual(
    await decide(200, { redirectUri: "https://app.example.test/?code=1" }),
    { kind: "answered", redirectUri: "https://app.example.test/?code=1" },
  );
  const { url, init } = sent!;
  assert.equal(
    url,
    "https://weaver.example.test/weaver/oauth/authorize/decision",
  );
  assert.equal(new Headers(init.headers).get("X-Weaver-Csrf"), "proof");
  assert.deepEqual(JSON.parse(String(init.body)), {
    ...request,
    approved: true,
  });

  assert.deepEqual(await decide(428, { code: "REAUTH_REQUIRED" }), {
    kind: "password",
  });
  assert.deepEqual(
    await decide(400, {
      error: "invalid_client",
      redirectUri: "https://elsewhere.example.test/",
    }),
    { kind: "refused", code: "invalid_client" },
  );
});
