// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  oidcFormOf,
  oidcInputOf,
  type OidcProvider,
} from "../src/lib/oidc-provider.ts";
import {
  beforeLinking,
  carrySetupSignIn,
  offerSetupSignIn,
  setupSignInReturn,
  takeSetupSignIn,
} from "../src/lib/setup-sign-in.ts";

/** A saved provider, as `oidcSettings` serves it. */
const SAVED: OidcProvider = {
  displayName: "Example",
  issuer: "https://sso.example.test/o/weaver/",
  clientId: "weaver",
  hasClientSecret: true,
  extraScopes: ["groups", "offline"],
  groupsClaim: "groups",
  requiredGroup: null,
  allowedSubject: null,
  hasCaCertificate: false,
  enabled: false,
  passwordLoginDisabled: false,
};

function memoryStorage() {
  const held = new Map<string, string>();
  return {
    held,
    getItem: (key: string) => held.get(key) ?? null,
    setItem: (key: string, value: string) => void held.set(key, value),
    removeItem: (key: string) => void held.delete(key),
  };
}

test("the step is carried over one page load only", () => {
  const storage = memoryStorage();
  for (const entry of ["offer", "linking"] as const) {
    carrySetupSignIn(entry, () => storage);
    assert.equal(
      takeSetupSignIn(() => storage),
      entry,
    );
    assert.equal(
      takeSetupSignIn(() => storage),
      null,
    );
  }
});

test("an unknown held value opens the app and is cleared", () => {
  const storage = memoryStorage();
  carrySetupSignIn("offer", () => storage);
  const [key] = storage.held.keys();
  storage.held.set(key!, "other");
  assert.equal(
    takeSetupSignIn(() => storage),
    null,
  );
  assert.equal(storage.held.size, 0);
});

test("a browser without storage opens the app", () => {
  const refused = () => {
    throw new Error("storage is off");
  };
  carrySetupSignIn("offer", refused);
  assert.equal(takeSetupSignIn(refused), null);
});

test("coming back is decided by the saved provider and the reason", () => {
  const linked = { ...SAVED, allowedSubject: "subject-1" };
  assert.equal(setupSignInReturn(linked, null), "enable");
  assert.equal(setupSignInReturn({ ...linked, enabled: true }, null), "linked");
  // Back from the provider without signing in there.
  assert.equal(setupSignInReturn(SAVED, null), "form");
  assert.equal(setupSignInReturn(null, null), "form");
  assert.equal(setupSignInReturn(linked, "SIGN_IN_EXPIRED"), "form");
});

test("the provider is saved turned off and without an account before linking", () => {
  const form = {
    ...oidcFormOf(null),
    displayName: "Example",
    issuer: " https://sso.example.test/o/weaver/ ",
    clientId: "weaver",
    clientSecret: "typed",
    allowedSubject: "of-another-provider",
  };
  assert.deepEqual(oidcInputOf(beforeLinking(form)), {
    displayName: "Example",
    issuer: "https://sso.example.test/o/weaver/",
    clientId: "weaver",
    clientSecret: "typed",
    extraScopes: [],
    groupsClaim: "groups",
    requiredGroup: null,
    allowedSubject: null,
    enabled: false,
    passwordLoginDisabled: false,
  });
});

test("turning a linked provider on keeps its account and its saved secret", () => {
  const input = oidcInputOf({
    ...oidcFormOf({ ...SAVED, allowedSubject: "subject-1" }),
    enabled: true,
  });
  assert.equal(input.enabled, true);
  assert.equal(input.allowedSubject, "subject-1");
  assert.deepEqual(input.extraScopes, ["groups", "offline"]);
  assert.equal("clientSecret" in input, false);
  assert.equal("caCertificate" in input, false);
});

test("setup offers the step in a browser and not in the Android app", () => {
  const storage = memoryStorage();
  for (const app of ["phone", "tv"] as const) {
    offerSetupSignIn(app, () => storage);
    assert.equal(
      takeSetupSignIn(() => storage),
      null,
    );
  }
  offerSetupSignIn(null, () => storage);
  assert.equal(
    takeSetupSignIn(() => storage),
    "offer",
  );
});
