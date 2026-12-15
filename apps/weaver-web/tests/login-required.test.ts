// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  continueThroughProxy,
  recheckLoginRequired,
  signInThroughProxy,
  watchForSignOut,
} from "../src/lib/login-required.ts";

test("browser refusals recheck sign-in without replaying the refused request", async (t) => {
  const oldWindow = Object.getOwnPropertyDescriptor(globalThis, "window");
  const oldDocument = Object.getOwnPropertyDescriptor(globalThis, "document");
  const statusUrl = "http://localhost:9090/api/auth/status";
  const calls: string[] = [];
  let status = 403;
  t.mock.method(globalThis, "fetch", async (input: RequestInfo | URL) => {
    const url = String(input);
    calls.push(url);
    return url === statusUrl
      ? Response.json({ enabled: true, authenticated: false })
      : new Response(null, { status });
  });
  const browser = { fetch: globalThis.fetch };
  Object.defineProperty(globalThis, "window", {
    configurable: true,
    value: browser,
  });
  Object.defineProperty(globalThis, "document", {
    configurable: true,
    value: { baseURI: "http://localhost:9090/" },
  });
  try {
    watchForSignOut();
    for (const refusal of [401, 403]) {
      status = refusal;
      calls.length = 0;
      const response = await browser.fetch("http://localhost:9090/graphql", {
        method: "POST",
      });
      assert.equal(response.status, refusal);
      assert.deepEqual(calls, ["http://localhost:9090/graphql", statusUrl]);
      await recheckLoginRequired();
    }
    for (const [url, responseStatus] of [
      ["http://localhost:9090/graphql", 500],
      ["http://localhost:8080/graphql", 403],
      ["http://localhost:9090/api/login", 403],
      ["http://localhost:9090/api/auth/proxy-login", 401],
    ] as const) {
      status = responseStatus;
      calls.length = 0;
      await browser.fetch(url);
      assert.deepEqual(calls, [url]);
    }
  } finally {
    if (oldWindow) Object.defineProperty(globalThis, "window", oldWindow);
    else Reflect.deleteProperty(globalThis, "window");
    if (oldDocument) Object.defineProperty(globalThis, "document", oldDocument);
    else Reflect.deleteProperty(globalThis, "document");
  }
});

test("a proxy-vouched browser opens its session before the sign-in page decides", async (t) => {
  const oldDocument = Object.getOwnPropertyDescriptor(globalThis, "document");
  const statusUrl = "http://localhost:9090/api/auth/status";
  const proxyLoginUrl = "http://localhost:9090/api/auth/proxy-login";
  const calls: string[] = [];
  let proxyLoginStatus = 200;
  t.mock.method(
    globalThis,
    "fetch",
    async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push(`${init?.method ?? "GET"} ${url}`);
      if (url === proxyLoginUrl) {
        return new Response(null, { status: proxyLoginStatus });
      }
      return Response.json({
        enabled: true,
        authenticated: true,
        proxySignIn: false,
      });
    },
  );
  Object.defineProperty(globalThis, "document", {
    configurable: true,
    value: { baseURI: "http://localhost:9090/" },
  });
  const offered = { enabled: true, authenticated: false, proxySignIn: true };
  try {
    const after = await signInThroughProxy(offered);
    assert.equal(after.authenticated, true);
    assert.equal(after.proxySignIn, false);
    assert.deepEqual(calls, [`POST ${proxyLoginUrl}`, `GET ${statusUrl}`]);

    // A refusal leaves the answer as it was, so the sign-in page shows.
    calls.length = 0;
    proxyLoginStatus = 401;
    assert.deepEqual(await signInThroughProxy(offered), offered);
    assert.deepEqual(calls, [`POST ${proxyLoginUrl}`]);

    // Nothing is asked for when the answer offers nothing.
    calls.length = 0;
    const signedIn = { enabled: true, authenticated: true, proxySignIn: false };
    assert.equal(await signInThroughProxy(signedIn), signedIn);
    const plain = { enabled: true, authenticated: false };
    assert.equal(await signInThroughProxy(plain), plain);
    assert.deepEqual(calls, []);
  } finally {
    if (oldDocument) Object.defineProperty(globalThis, "document", oldDocument);
    else Reflect.deleteProperty(globalThis, "document");
  }
});

test("a browser that signed out is offered the proxy, never signed in by it", async (t) => {
  const oldDocument = Object.getOwnPropertyDescriptor(globalThis, "document");
  const proxyLoginUrl = "http://localhost:9090/api/auth/proxy-login";
  const calls: string[] = [];
  let proxyLoginStatus = 200;
  t.mock.method(
    globalThis,
    "fetch",
    async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push(`${init?.method ?? "GET"} ${String(input)}`);
      return new Response(null, { status: proxyLoginStatus });
    },
  );
  Object.defineProperty(globalThis, "document", {
    configurable: true,
    value: { baseURI: "http://localhost:9090/" },
  });
  try {
    const signedOut = {
      enabled: true,
      authenticated: false,
      proxySignIn: true,
      signedOut: true,
    };
    assert.equal(await signInThroughProxy(signedOut), signedOut);
    assert.deepEqual(calls, []);

    // "Continue with your proxy" opens the session and reloads.
    let reloads = 0;
    assert.equal(await continueThroughProxy(() => reloads++), true);
    assert.equal(reloads, 1);
    assert.deepEqual(calls, [`POST ${proxyLoginUrl}`]);

    // A refusal stays on the sign-in page.
    calls.length = 0;
    proxyLoginStatus = 401;
    assert.equal(await continueThroughProxy(() => reloads++), false);
    assert.equal(reloads, 1);
    assert.deepEqual(calls, [`POST ${proxyLoginUrl}`]);
  } finally {
    if (oldDocument) Object.defineProperty(globalThis, "document", oldDocument);
    else Reflect.deleteProperty(globalThis, "document");
  }
});
