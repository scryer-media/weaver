// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  canSignOut,
  isDeviceSession,
  isPairingOffered,
  noteAuthStatus,
  recheckLoginRequired,
  signInWaysOf,
  watchForSignOut,
} from "../src/lib/login-required.ts";
import { signInActions } from "../src/lib/sign-in-actions.ts";

test("the Android app's own window has nothing to sign out of", () => {
  noteAuthStatus({ enabled: true, authenticated: true });
  assert.equal(isDeviceSession(), false);
  assert.equal(canSignOut(), true);

  noteAuthStatus({ enabled: true, authenticated: true, deviceSession: true });
  assert.equal(isDeviceSession(), true);
  assert.equal(canSignOut(), false);

  noteAuthStatus({ enabled: false, authenticated: true, deviceSession: true });
  assert.equal(canSignOut(), false);

  noteAuthStatus({ enabled: true, authenticated: true, deviceSession: false });
  assert.equal(isDeviceSession(), false);
  assert.equal(canSignOut(), true);
});

test("Security offers the device window no sign-out and no first password", () => {
  assert.deepEqual(signInActions(true, false), {
    password: false,
    signOutEverywhere: false,
  });
  assert.deepEqual(signInActions(true, true), {
    password: true,
    signOutEverywhere: false,
  });
  for (const login of [true, false]) {
    assert.deepEqual(signInActions(false, login), {
      password: true,
      signOutEverywhere: true,
    });
  }
});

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
      ["http://localhost:9090/api/auth/passkey/start", 401],
      ["http://localhost:9090/api/auth/passkey/finish", 401],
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

test("the Android app offers no provider or passkey, and leaves the password as the server says", () => {
  for (const passwordLogin of [true, false]) {
    const status = {
      enabled: true,
      oidc: { displayName: "Example" },
      passwordLogin,
      passkey: true,
    };
    assert.deepEqual(signInWaysOf(status, null), {
      provider: "Example",
      password: passwordLogin,
      passkey: true,
    });
    for (const app of ["phone", "tv"] as const) {
      assert.deepEqual(signInWaysOf(status, app), {
        provider: null,
        password: passwordLogin,
        passkey: false,
      });
    }
  }
});

test("a browser is offered pairing only while it has no access", () => {
  noteAuthStatus({ enabled: false, authenticated: false, pairing: false });
  assert.equal(isPairingOffered(), false);
  noteAuthStatus({ enabled: false, authenticated: true, pairing: true });
  assert.equal(isPairingOffered(), false);
  noteAuthStatus({ enabled: false, authenticated: false, pairing: true });
  assert.equal(isPairingOffered(), true);
});
